# demux_realm

`demux_realm` contains the active Yggdrasil realm for demultiplexing planning and
pre-demux metadata preparation.

The realm currently:

* registers a `ygg.realm` entry point named `dmx_realm`;
* watches `demux_sample_info` and `flowcell_status` CouchDB changes;
* builds one Yggdrasil plan per flowcell: shared runfolder validation and
  metadata preparation, plus one independent branch per lane/settings
  combination;
* prepares the pre-demux `x_flowcells` document from runfolder XML files,
  sample-sheet payloads, and uploaded LIMS metadata.

## Setup

### Create and activate a Python 3.11 environment:

```bash
conda create -n ygg python=3.11
conda activate ygg
```

### Install Yggdrasil and this repository in editable mode:

The realm needs a Yggdrasil revision with independent-branch execution
(`failure_policy="continue_independent"`). That support is on the `dev` branch
and not yet on `main`, so cloning Yggdrasil's default branch is not enough.
There is no released minimum version yet. The realm was tested against `dev` at
`a461df6bd8606cd97ad0b669ef6e4c4f23160e43`.

```bash
git clone https://github.com/NationalGenomicsInfrastructure/Yggdrasil.git
git -C Yggdrasil checkout dev
# Or the tested revision:
# git -C Yggdrasil checkout a461df6bd8606cd97ad0b669ef6e4c4f23160e43
pip install -e Yggdrasil

git clone https://github.com/NationalGenomicsInfrastructure/demux_realm.git
pip install -e "demux_realm[dev]"
```

Yggdrasil is kept out of the base install so the package can still be
installed without fetching a Git dependency. The `ygg` extra installs
Yggdrasil's `dev` branch instead of a local clone:

```bash
pip install -e ".[ygg,dev]"
```

To pin the tested revision without a local clone:

```bash
pip install "yggdrasil @ git+https://github.com/NationalGenomicsInfrastructure/Yggdrasil.git@a461df6bd8606cd97ad0b669ef6e4c4f23160e43"
```

## Yggdrasil Entry Point

On startup, Yggdrasil discovers the realm through `pyproject.toml`:

```toml
[project.entry-points."ygg.realm"]
dmx_realm = "demux_realm.descriptor:get_realm_descriptor"
```

The descriptor returns the `dmx_realm` realm with:

* `DemuxHandler`
* CouchDB watch specs for `demux_sample_info_db`
* CouchDB watch specs for `flowcell_status_db`

## Configuration

Deployment settings live in a JSON file, `dmx_realm.json`, in Yggdrasil's
`common/configurations/` directory (`dev_dmx_realm.json` takes precedence in dev
mode). Credentials do not belong in it. `nextflow.profile`, `nextflow.work_base`
and `nextflow.outdir_base` are required (they depend on the deployment); every
other key is optional. Unknown keys are rejected:

| Key | Default | Meaning |
|---|---|---|
| `hpc_base_path` | `""` | Prefix for the flowcell's `destination_path` |
| `nextflow.pipeline` | `nf-core/demultiplex` | Pipeline name or path |
| `nextflow.profile` | required | Nextflow `-profile` |
| `nextflow.common_config` | none | Extra Nextflow config passed with `-c` |
| `nextflow.work_base` | required | Base for per-branch work directories |
| `nextflow.outdir_base` | required | Base for per-branch results |
| `nextflow.extra_args` | `[]` | Extra command-line arguments |
| `nextflow.skip_tools` | `[]` | Default tools to skip (`--skip_tools`) when a samplesheet does not say |
| `nextflow.executor` | `local` | Run Nextflow as a local subprocess (`local`) or as an sbatch job (`slurm`) |
| `nextflow.sbatch_cpus` | `4` | sbatch `--cpus-per-task` (`slurm` executor) |
| `nextflow.sbatch_time` | `240:00:00` | sbatch `--time` (`slurm` executor) |
| `nextflow.sbatch_partition` | required with `slurm` | sbatch `--partition` (`slurm` executor); partition names are site-specific |
| `nextflow.sbatch_account` | none | sbatch `--account` (`slurm` executor); omitted means the user's default account |

Options that differ between samplesheets come from the `demux_sample_info`
document instead: a `commandline_options.nextflow` section on an individual
samplesheet entry,

```json
{"lane": 1, "commandline_options": {"nextflow": {"skip_tools": ["samshee"]}}, "...": "..."}
```

wins over the config default. Unknown tool sections or keys are rejected.
`skip_tools` is passed as `--skip_tools`; when neither the entry nor the
config names tools, nothing is skipped. Invalid values reject the proposal
at planning time.

## Planning

A change to either source document is planned the same way. The handler fetches
the counterpart document, matching `SC...` and `ASC...` flowcell IDs, and checks
that the flowcell has been transferred (`transferred_to_hpc` and
`final_transfer_started` with a `destination_path`). The runfolder path is
`<destination_path>/<runfolder_id>`, prefixed by the realm config's
`hpc_base_path` when set (see [Configuration](#configuration)).
The result must be absolute; a relative path would depend on the executing
process's working directory, so the proposal is rejected instead.

For a ready flowcell with `L` lanes and `N` valid lane/settings combinations
the handler returns one plan, run automatically, with `4 + 3L + 6N` steps:

- 4 flowcell steps: `validate_runfolder`, `setup_common_demux_dir`,
  `upsert_x_flowcell_pre_demux` and `prune_stale_lanes`;
- 3 steps per lane: `clean_lane` and the two aggregate steps;
- 6 steps per lane/settings branch: `generate_samplesheet`,
  `execute_demux`, `collect_results`, `symlink_fastqs`, `upload_results` and
  `symlink_multiqc_report`.

That counts the steps in the plan, not the steps that run: on a later run,
steps whose fingerprint is unchanged (for example every step of an unchanged
lane) are reused instead.

| Field | Value |
|---|---|
| `plan_id` | `dmx_realm:<canonical_flowcell_id>:demux` |
| `scope` | `{"kind": "flowcell", "id": "<canonical_flowcell_id>"}` |
| `failure_policy` | `continue_independent` |

```text
validate_runfolder
├── upsert_x_flowcell_pre_demux
├── setup_common_demux_dir
│   ├── lane_1__clean_lane
│   │   ├── lane_1_settings_0__generate_samplesheet
│   │   │   └── lane_1_settings_0__execute_demux
│   │   │       ├── lane_1_settings_0__symlink_fastqs
│   │   │       ├── lane_1_settings_0__symlink_multiqc_report
│   │   │       └── lane_1_settings_0__collect_results
│   │   │           └── lane_1_settings_0__upload_results
│   │   └── lane_1_settings_1__generate_samplesheet
│   │       └── ...
│   └── lane_2__clean_lane
│       └── ...
└── prune_stale_lanes

lane_<n>__clean_lane also depends on every step in the handler's
branch_prerequisites (validate_runfolder by default).

lane_<n>__aggregate_illumina_stats, lane_<n>__aggregate_undetermined_stats
    depend on every upload_results step of lane <n>
```

**Lanes are re-demultiplexed whole.** A lane is the smallest unit that is
re-demultiplexed, even when it holds several settings groups.
`lane_<n>__clean_lane` carries a `lane_digest`, a hash of all of the lane's
samplesheet entries, their Nextflow options and the `demux_sample_info`
metadata, so changing any of the lane's samplesheets re-runs it. It removes,
for every settings index of the lane (including ones no longer planned), the
Nextflow results and work directories, the links into the results in the
runfolder's `Demultiplexing` directory (FASTQ links and the
`MultiQC_reports` links) and the lane's samplesheet links in the
runfolder's `Samplesheets` directory. Removing the work directories means
`-resume` cannot reuse any earlier task, so the lane is demultiplexed from
scratch. Each run then writes a new random token to
`lane_<n>/cleanup.token` under the plan's artifact directory, and every later
step of the lane declares that file as an input: whenever the cleanup has run,
all of the lane's later steps run again. Unchanged lanes are reused.

The `x_flowcells` document is deliberately not cleaned, so operators keep
seeing the earlier results while a lane is re-demultiplexed.

Each branch's parsed bcl-convert reports are stored under one field of the
`x_flowcells` document, nested by lane and then settings index:

```json
"demux_realm_bclconvert_reports": {
  "lane_1": {
    "settings_0": {"Demultiplex_Stats": [...], "Quality_Metrics": [...], "Top_Unknown_Barcodes": [...]},
    "settings_1": {...}
  },
  "lane_2": {"settings_0": {...}}
}
```

Each branch's `upload_results` replaces only its own
`lane_<n>` → `settings_<i>` entry and carries every other entry over, so
branches never overwrite each other's reports. Once all of a lane's branches
have uploaded, the lane's aggregate steps drop the lane's entries for
settings indices no longer planned and rebuild `illumina` and `Undetermined`
from every entry in the field. Only those two derived fields are read by the
StatusDB views; the reports field is the realm's own source data for them.

`Undetermined` sums each lane's `Top_Unknown_Barcodes` counts, except on a
shared lane (one with two or more settings entries, e.g. projects with
different index lengths). There each run reports the other projects' reads as
undetermined, so the lane takes the counts from BioMate's
[waif](https://github.com/NationalGenomicsInfrastructure/BioMate/blob/main/docs/waif.md)
instead: only the barcodes undetermined in every run, with the mean count.
The aggregate step writes the stored reports back as
`<branch>/Reports/Top_Unknown_Barcodes.csv` files and runs
`biomate waif --bclconvert-reports` on them; a BioMate version with that
option must be on the `PATH` of the Yggdrasil process.

`prune_stale_lanes` removes the results and work directories, FASTQ links and
samplesheet links of lanes no longer in the samplesheets. Their `lane_<n>` reports are not removed, and stay
in the aggregated stats until removed by hand.

A retry after a failed branch re-runs only that branch: the lane's
`clean_lane` step is reused, so successful siblings keep their results. To
re-demultiplex a lane whose samplesheets did not change, remove its
`lane_<n>__clean_lane` step directory under the plan's work root; the whole
lane then runs again.

**Metadata relationship.** The metadata update and each lane's `clean_lane`
step depend only on `validate_runfolder`. If the metadata update fails, the
branches still run, and the attempt ends failed. To make lanes wait for it
instead, add `upsert_x_flowcell_pre_demux` to `DemuxHandler.branch_prerequisites`:
its failure then blocks every lane.

**Branch identity.** Every samplesheet entry needs a top-level `lane`: a
non-negative integer or a string of digits (`1`, `"1"` and `"01"` are the same
lane). `settings_index` is a non-negative integer or a string of digits. A
lane's only entry may omit it and gets settings `0`; a lane with several entries
needs an explicit, distinct `settings_index` on each. Every
`BCLConvert_Data` row's `Lane` must match its entry's lane. Branches are ordered
by lane, then settings index, whatever the order of the source entries.

**Deferred and rejected proposals.** Neither produces work: the handler returns
one draft with no steps and `auto_run=False`, under the combined plan ID once
the flowcell is known. A proposal is deferred (`Deferred: ...`) while a
prerequisite is missing, such as the counterpart document, a transfer event, or
the samplesheets. It is rejected (`Rejected: ...`) when the runfolder path is
not absolute, a samplesheet's `skip_tools` is invalid, or any samplesheet entry is invalid; for samplesheet problems, the
draft's `preview["issues"]` lists every one with its entry
index. No shared step or valid branch runs for a rejected proposal.

Yggdrasil stores every draft under its plan ID, so a deferred or rejected draft
replaces the flowcell's stored plan. It does not cancel an attempt that is
already running.

**Parameters and preview.** Step parameters hold only what the steps use:
validation gets the runfolder identity, the metadata update gets every
samplesheet and the LIMS information, and each branch gets its own entry and
`demux_sample_info` metadata. Source document IDs, revisions and the trigger
source are recorded in the draft's preview only, so they never invalidate reuse.

## Execution

| Step | What it does now |
|---|---|
| `validate_runfolder` | Validates that the run folder exists on the HPC |
| `setup_common_demux_dir` | Creates the runfolder's `Demultiplexing`, `Demultiplexing/MultiQC_reports` and `Samplesheets` directories |
| `upsert_x_flowcell_pre_demux` | Reads `RunInfo.xml` and `RunParameters.xml`, then writes the `x_flowcells` document through DataAccess |
| `generate_samplesheet` | Validates the entry again, writes `SampleSheet.csv` and links it as `Samplesheets/<FCID>_lane_<n>_settings_<i>_SampleSheet.csv` in the runfolder |
| `execute_demux` | Runs one `nf-core/demultiplex` Nextflow instance per branch on the sheet its `generate_samplesheet` step wrote |
| `symlink_multiqc_report` | Links the branch's `multiqc/multiqc_report.html` as `Demultiplexing/MultiQC_reports/lane_<n>_settings_<i>_multiqc_report.html`; links nothing when the branch made no report |
| `collect_results`, `upload_results` | `collect_results` counts the branch's FASTQ and MultiQC outputs; `upload_results` is a simulation that only logs |

`execute_demux` finds its samplesheet through the scenario's `samplesheet_path`
(workdir-relative to the sibling `generate_samplesheet` step, also declared in
the step's `inputs`), anchored on the plan directory. The path may not leave the
plan directory and the file must exist; otherwise the step fails permanently.

`generate_samplesheet` declares its samplesheet as a required output, relative
to its own step work directory. The metadata update
declares both XML files as inputs, so editing either re-runs it. A step is
reused on a later attempt when its parameters, declared inputs and declared
outputs are unchanged and its outputs still exist; removing a declared output
re-runs its producer. Re-running a step does not by itself re-run the steps that
depend on it.

When a branch step fails, the rest of that branch is blocked and every other
branch continues. The attempt then ends failed and its request is finished.
Approving the plan again does not rerun it: raise the plan document's
`run_token` with a revision-checked update, as described in Yggdrasil's plan
execution reference. Changing a source document instead regenerates the plan as
a new generation.

> **Warning: `x_flowcells` documents are replaced, not merged.** The metadata
> update saves by `name` with `mode="upsert"`. When a matching document exists,
> its whole body is replaced; only `_id`, `_rev` and the demux results (the
> `demux_realm_bclconvert_reports`, `illumina` and `Undetermined` fields)
> are kept, so other fields written by other processes (for example post-demux
> `Json_Stats`) are lost. Plan and
> step IDs changed with the single-plan layout, so the first combined run for a
> flowcell repeats the metadata update and overwrites any existing document.
> Test against a disposable `x_flowcells` destination. A field-preserving write
> is a separate follow-up, needed before running against documents whose other
> fields must survive.

## Manual smoke test

1. Run one daemon with its own test internal storage, work root and event spool
   (`work_root` or `YGG_WORK_ROOT`, `YGG_EVENT_SPOOL`). Configure the
   `demux_sample_info_db`, `flowcell_status_db` and `x_flowcells_db`
   connections to test databases. `--dev` changes only the default work and
   spool paths; it does not redirect DataAccess writes.
2. Before enabling combined planning for a flowcell, let any old
   `dmx_realm:<fcid>:init` and `...:lane_<n>:settings_<m>` plans finish, or stop
   them, and make sure none will run again. Yggdrasil cannot tell that old and
   new plans overlap, because their plan IDs differ. Keep their records; nothing
   needs deleting or migrating.
3. Prepare matching source documents and a test runfolder containing
   `RunInfo.xml` and `RunParameters.xml`. With the watchers running, change the
   `demux_sample_info` document. Check that exactly one new plan
   `dmx_realm:<fcid>:demux` appears, with the flowcell scope, the
   `continue_independent` policy and the graph above. Repeat with a change to
   the `flowcell_status` document.
4. Inspect the attempt report or ops snapshot, the files under
   `<work_root>/dmx_realm:<fcid>:demux/<step_id>/`, and the saved `x_flowcells`
   document. Branch-failure behavior is covered by the automated tests; a
   malformed source document is rejected at planning and runs nothing.
5. Request a rerun by raising the plan's `run_token` with a revision-checked
   update, and check that unchanged steps are reused.

The first combined run repeats work: its plan and step IDs are new, so there are
no earlier results to reuse. Do not copy old success markers. Repeated source
changes may regenerate the plan more than once.

## Repository Layout

```text
demux_realm/
├── demux_realm/
│   ├── __init__.py
│   ├── descriptor.py
│   ├── handler.py
│   ├── recipes.py
│   ├── steps.py
│   └── utils.py
├── tests/
├── README.md
├── pyproject.toml
└── LICENSE
```

## Development

Run the test suite:

```bash
pytest
```

The execution tests run plans through the real Yggdrasil engine and coordinator
in temporary directories, with DataAccess replaced by a fake; they write to no
database.

Check that the package imports from the repository root:

```bash
python -c "import demux_realm; from demux_realm.descriptor import get_realm_descriptor"
```
