import csv
import logging
import os
import re
import shutil
import subprocess
import tempfile
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Annotated, Any

from yggdrasil.flow.artifacts import SimpleArtifactRef
from yggdrasil.flow.errors import PermanentStepError
from yggdrasil.flow.model import StepResult
from yggdrasil.flow.step import In, Out, StepContext, step

from .config import load_realm_config
from .nextflow import (
    NextflowSettings,
    branch_outdir,
    branch_run_tag,
    branch_launch_dir,
    branch_work_dir,
    build_nextflow_command,
    build_slurm_batch_script,
    parse_run_options,
    run_nextflow,
    slurm_job_name,
)
from .utils import (
    RUN_INFO_XML,
    RUN_PARAMETERS_XML,
    SAMPLESHEETS_DIRNAME,
    build_lims_lookup,
    build_x_flowcell_payload,
    derive_xflowcell_name,
    flatten_samplesheets,
    parse_run_info_xml,
    parse_run_parameters_xml,
    render_bcl_convert_samplesheet,
    samplesheet_link_lane,
    samplesheet_link_name,
    validate_lane_payload,
)

logger = logging.getLogger(__name__)

SAMPLESHEET = SimpleArtifactRef(
    key_name="samplesheet",
    folder="samplesheets",
    filename="SampleSheet.csv",
)


def _read_csv_rows(csv_path: Path) -> list[dict[str, str]]:
    """Read a CSV file into a list of row dicts."""
    if not csv_path.is_file():
        return []
    with csv_path.open(newline="") as handle:
        reader = csv.DictReader(handle)
        return [dict(row) for row in reader]


def _branch_reports_dir(outdir: Path, canonical_flowcell_id: str) -> Path:
    """Return the branch's Reports directory: outdir/<FCID>/Reports."""
    return outdir / canonical_flowcell_id / "Reports"


def _load_demux_metadata(reports_dir: Path) -> dict[str, list[dict[str, str]]]:
    """Return the parsed Demultiplex_Stats.csv / Quality_Metrics.csv / Top_Unknown_Barcodes.csv rows.

    `reports_dir` must already point at the branch's Reports directory (see
    `_branch_reports_dir`); it is not appended here.
    """
    metadata: dict[str, list[dict[str, str]]] = {}
    for filename in (
        "Demultiplex_Stats.csv",
        "Quality_Metrics.csv",
        "Top_Unknown_Barcodes.csv",
    ):
        rows = _read_csv_rows(reports_dir / filename)
        if rows:
            metadata[filename.removesuffix(".csv")] = rows
    return metadata


#: Subdirectory of the runfolder's Demultiplexing directory that holds a link
#: to each branch's MultiQC report (see symlink_multiqc_report).
MULTIQC_REPORTS_DIRNAME = "MultiQC_reports"


# Per-branch directory names under <base>/<FCID>, e.g. "lane_1_settings_0"
# (see nextflow.branch_run_tag).
_BRANCH_DIR_RE = re.compile(r"^lane_(?P<lane>[^_]+)_settings_[^_]+$")


def _mapping_at(value: Any, where: str) -> dict[str, Any]:
    """Return a shallow copy of value, which must be a mapping or missing."""
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise PermanentStepError(
            f"x_flowcells {where} is a {type(value).__name__}, not an object.",
            advice="Fix or remove the document's demux_realm_bclconvert_reports field.",
        )
    return dict(value)


def _with_branch_report(
    doc: dict[str, Any], lane_id: object, settings_index: object, report: Any
) -> dict[str, Any]:
    """Return doc's reports field with one branch's report set.

    The x_flowcells field demux_realm_bclconvert_reports holds every branch's
    parsed bcl-convert reports as
    {"lane_<n>": {"settings_<i>": {"Demultiplex_Stats": [rows], ...}}}.
    upload_results writes one branch's entry; the lane aggregate steps read
    all of them.

    Each level on the way to the branch's entry is copied rather than
    replaced, so the reports of every other lane, and of the lane's other
    settings indices, are carried over unchanged.
    """
    reports = _mapping_at(
        doc.get("demux_realm_bclconvert_reports"), "demux_realm_bclconvert_reports"
    )
    lane_key = f"lane_{lane_id}"
    lane = _mapping_at(
        reports.get(lane_key), f"demux_realm_bclconvert_reports.{lane_key}"
    )
    lane[f"settings_{settings_index}"] = report
    reports[lane_key] = lane
    return reports


def _branch_reports(doc: dict[str, Any]) -> list[dict[str, Any]]:
    """Return every branch's report on doc, all lanes, in stored order."""
    reports = _mapping_at(
        doc.get("demux_realm_bclconvert_reports"), "demux_realm_bclconvert_reports"
    )
    found = []
    for lane_key, lane in reports.items():
        where = f"demux_realm_bclconvert_reports.{lane_key}"
        for settings_key, report in _mapping_at(lane, where).items():
            found.append(_mapping_at(report, f"{where}.{settings_key}"))
    return found


def _drop_superseded_reports(doc: dict[str, Any], scenario: dict) -> list[str]:
    """Remove from doc the lane's reports of settings indices no longer planned.

    Called by the lane's aggregate steps, once every branch of the lane has
    uploaded: until then the earlier results stay visible to operators.
    Reports of the lane's planned settings indices were already overwritten
    by their upload_results steps; other lanes' reports are left alone.

    Returns:
        The removed entries, e.g. ["lane_1/settings_1"].
    """
    reports = _mapping_at(
        doc.get("demux_realm_bclconvert_reports"), "demux_realm_bclconvert_reports"
    )
    lane_key = f"lane_{scenario['lane_id']}"
    lane = _mapping_at(
        reports.get(lane_key), f"demux_realm_bclconvert_reports.{lane_key}"
    )
    planned = {f"settings_{index}" for index in scenario["settings_indices"]}
    superseded = sorted(key for key in lane if key not in planned)
    if not superseded:
        return []
    for key in superseded:
        del lane[key]
    reports[lane_key] = lane
    doc["demux_realm_bclconvert_reports"] = reports
    return [f"{lane_key}/{key}" for key in superseded]


def _branch_dirs(
    base: Path, canonical_flowcell_id: str, drop_lane: Callable[[str], bool]
) -> list[Path]:
    """Return the branch directories under base/<FCID> whose lane drop_lane selects.

    Raises:
        PermanentStepError: If the flowcell ID could point outside base.
    """
    if (
        not canonical_flowcell_id
        or canonical_flowcell_id in (".", "..")
        or ("/" in canonical_flowcell_id)
    ):
        raise PermanentStepError(
            f"Refusing to clean up for flowcell ID {canonical_flowcell_id!r}.",
            advice="The canonical flowcell ID must be a single path component.",
        )
    flowcell_dir = base / canonical_flowcell_id
    if not flowcell_dir.is_dir():
        return []
    if not flowcell_dir.resolve().is_relative_to(base.resolve()):
        raise PermanentStepError(
            f"Refusing to clean up {flowcell_dir}: it resolves outside {base}.",
            advice="Check the realm config's work_base and outdir_base.",
        )
    return sorted(
        path
        for path in flowcell_dir.iterdir()
        if path.is_dir()
        and not path.is_symlink()
        and (match := _BRANCH_DIR_RE.match(path.name))
        and drop_lane(match["lane"])
    )


def _remove_branch_symlinks(demux_dir: Path, outdirs: list[Path]) -> list[str]:
    """Remove the links under demux_dir that point into any of outdirs.

    Links are searched at any depth, since symlink_fastqs places sample FASTQs
    in project/sample subdirectories and symlink_multiqc_report places reports
    in MULTIQC_REPORTS_DIRNAME. Dangling links count too: their target may
    already be gone. Subdirectories left empty are removed as well, except
    MULTIQC_REPORTS_DIRNAME, which setup_common_demux_dir creates.
    """
    if not outdirs or not demux_dir.is_dir():
        return []
    # Resolve both sides, so links through symlinked directories still match.
    resolved_outdirs = [outdir.resolve() for outdir in outdirs]
    removed = []
    # Directories that lost a link or a subdirectory; only these are pruned,
    # so empty directories created by someone else stay.
    emptied: set[Path] = set()
    # Bottom-up, so a directory is visited after its contents were removed.
    # Links to directories are listed in dirnames but never followed.
    for dirpath, dirnames, filenames in os.walk(demux_dir, topdown=False):
        directory = Path(dirpath)
        for name in sorted([*dirnames, *filenames]):
            link = directory / name
            if not link.is_symlink():
                continue
            target = link.resolve()
            if any(target.is_relative_to(outdir) for outdir in resolved_outdirs):
                link.unlink()
                removed.append(str(link))
                emptied.add(directory)
        if (
            directory != demux_dir
            and directory != demux_dir / MULTIQC_REPORTS_DIRNAME
            and directory in emptied
            and not any(directory.iterdir())
        ):
            directory.rmdir()
            emptied.add(directory.parent)
    return sorted(removed)


def _remove_samplesheet_links(
    samplesheets_dir: Path,
    canonical_flowcell_id: str,
    drop_lane: Callable[[str], bool],
) -> list[str]:
    """Remove this flowcell's samplesheet links of the lanes drop_lane selects.

    The links point into the plan's artifact directory, not into the Nextflow
    results, so they are matched by name (see samplesheet_link_name). Only
    links are removed; any other file in the directory is left alone.
    """
    if not samplesheets_dir.is_dir():
        return []
    removed = []
    for link in sorted(samplesheets_dir.iterdir()):
        if not link.is_symlink():
            continue
        lane = samplesheet_link_lane(canonical_flowcell_id, link.name)
        if lane is not None and drop_lane(lane):
            link.unlink()
            removed.append(str(link))
    return removed


def _link(link: Path, target: Path) -> None:
    """Make link point at target, replacing a stale or dangling link.

    An existing file that is not a link is left in place, with a warning.
    """
    link.parent.mkdir(parents=True, exist_ok=True)
    # is_symlink() also sees a dangling link, which exists() does not.
    if link.is_symlink() and link.resolve() != target.resolve():
        # Left by an earlier run that the cleanup did not cover.
        logger.warning("Replacing stale symlink %s", link)
        link.unlink()
    if not link.is_symlink() and not link.exists():
        link.symlink_to(target)
        logger.info("Symlinked %s to %s", target, link)
    else:
        logger.warning("Symlink already exists: %s, leaving in place", link)


def _remove_branch_results(
    scenario: dict, drop_lane: Callable[[str], bool]
) -> dict[str, Any]:
    """Remove the selected lanes' demultiplexing results from earlier runs.

    That is: their Nextflow results and work directories, the links in the
    runfolder's Demultiplexing directory that point into the results, and
    their samplesheet links in the runfolder's Samplesheets directory.
    Removing the work directories means -resume cannot reuse any earlier
    task, so the lane is demultiplexed from scratch. Settings indices that are
    no longer planned are matched too, since directories are selected by lane
    only.

    The x_flowcells document is deliberately kept, so operators keep seeing
    the earlier results while the lane is re-demultiplexed; the lane's own
    steps overwrite them when they finish.

    Returns:
        Metrics listing what was removed.
    """
    settings = load_realm_config().nextflow
    fcid = scenario["canonical_flowcell_id"]
    outdirs = _branch_dirs(settings.outdir_base, fcid, drop_lane)
    work_dirs = _branch_dirs(settings.work_base, fcid, drop_lane)
    runfolder = Path(scenario["hpc_runfolder_path"])

    links = _remove_branch_symlinks(runfolder / "Demultiplexing", outdirs)
    samplesheet_links = _remove_samplesheet_links(
        runfolder / SAMPLESHEETS_DIRNAME, fcid, drop_lane
    )
    for path in [*outdirs, *work_dirs]:
        shutil.rmtree(path)
        logger.info("Removed %s.", path)
    return {
        "removed_dirs": [str(path) for path in [*outdirs, *work_dirs]],
        "removed_symlinks": links,
        "removed_samplesheet_links": samplesheet_links,
    }


def _parse_int(value: str | None) -> int:
    """Parse a CSV integer cell, tolerating thousands separators and blanks."""
    text = (value or "").replace(",", "").strip()
    return int(text) if text else 0


def _parse_float(value: str | None) -> float:
    """Parse a CSV numeric cell, tolerating thousands separators and blanks."""
    text = (value or "").replace(",", "").strip()
    return float(text) if text else 0.0


def _fmt_int(value: float) -> str:
    """Format a count with thousands separators, e.g. 2101589 -> '2,101,589'."""
    return f"{round(value):,}"


def _fmt_pct(value: float) -> str:
    """Format a percentage/score to 2 decimal places, e.g. 98.2 -> '98.20'."""
    return f"{value:.2f}"


def _format_barcode_sequence(index: str) -> str:
    """Format a Demultiplex_Stats.csv "Index" value as "index1+index2" when
    dual-indexed, or just the single index when only one side is present.

    e.g. "ATCG-GCTA" -> "ATCG+GCTA", "ATCG-" -> "ATCG", "-GCTA" -> "GCTA".
    """
    parts = [part for part in index.split("-") if part]
    return "+".join(parts)


def _combine_quality_metrics(
    quality_rows: list[dict[str, str]],
) -> dict[tuple[str, str], dict[str, float]]:
    """Sum Quality_Metrics.csv rows per (Lane, SampleID), read 1 and 2 only.

    Quality_Metrics.csv has up to one row per ReadNumber (1, I1, I2, 2); index
    reads (I1/I2) are excluded so Yield/YieldQ30/QualityScoreSum reflect only
    the actual sequencing reads.
    """
    combined: dict[tuple[str, str], dict[str, float]] = {}
    for row in quality_rows:
        if row.get("ReadNumber") not in ("1", "2"):
            continue
        key = (row.get("Lane", ""), row.get("SampleID", ""))
        bucket = combined.setdefault(
            key, {"yield": 0.0, "yield_q30": 0.0, "quality_sum": 0.0}
        )
        bucket["yield"] += _parse_float(row.get("Yield"))
        bucket["yield_q30"] += _parse_float(row.get("YieldQ30"))
        bucket["quality_sum"] += _parse_float(row.get("QualityScoreSum"))
    return combined


def _build_illumina_stats(
    demux_stats_rows: list[dict[str, str]],
    quality_rows: list[dict[str, str]],
    sample_project: dict[str, str],
) -> dict[str, Any]:
    """Combine Demultiplex_Stats.csv and Quality_Metrics.csv rows (all lanes)
    into the legacy 'illumina.Demultiplex_Stats' document shape.

    Limitation: Demultiplex_Stats.csv/Quality_Metrics.csv only report reads
    that already passed filter, so there is no pre-filter ("raw") cluster
    count available from these two files. "% PFClusters" is reused from
    "% Reads" at the sample level; at the lane/flowcell level, where no
    equivalent column exists, raw is set to 0 as a placeholder until we
    know if its used anywhere.
    """
    quality_by_sample = _combine_quality_metrics(quality_rows)

    barcode_lane_statistics: list[dict[str, str]] = []
    lane_totals: dict[str, dict[str, float]] = {}

    for row in demux_stats_rows:
        lane = row.get("Lane", "")
        sample = row.get("SampleID", "")
        reads = _parse_int(row.get("# Reads"))
        perfect = _parse_int(row.get("# Perfect Index Reads"))
        one_mismatch = _parse_int(row.get("# One Mismatch Index Reads"))
        pct_reads = _parse_float(row.get("% Reads"))
        pct_perfect = _parse_float(row.get("% Perfect Index Reads"))
        pct_one_mismatch = _parse_float(row.get("% One Mismatch Index Reads"))

        qm = quality_by_sample.get(
            (lane, sample), {"yield": 0.0, "yield_q30": 0.0, "quality_sum": 0.0}
        )
        yield_bases = qm["yield"]
        mean_quality = (qm["quality_sum"] / yield_bases) if yield_bases else 0.0
        pct_q30 = (qm["yield_q30"] / yield_bases * 100) if yield_bases else 0.0

        barcode_lane_statistics.append(
            {
                "Lane": lane,
                # Sample_ID is "Sample_<name>"; show bare name like legacy TACA.
                "Sample": sample.removeprefix("Sample_"),
                "Barcode sequence": _format_barcode_sequence(row.get("Index") or "")
                or "unknown",
                "Project": sample_project.get(sample, "default"),
                "PF Clusters": _fmt_int(reads),
                "% of thelane": _fmt_pct(pct_reads),
                "% PFClusters": _fmt_pct(pct_reads),
                "% Perfectbarcode": _fmt_pct(pct_perfect),
                "% One mismatchbarcode": _fmt_pct(pct_one_mismatch),
                "Yield (Mbases)": _fmt_int(yield_bases / 1_000_000),
                "Mean QualityScore": _fmt_pct(mean_quality),
                "% >= Q30bases": _fmt_pct(pct_q30),
            }
        )

        totals = lane_totals.setdefault(
            lane,
            {
                "reads": 0.0,
                "perfect": 0.0,
                "one_mismatch": 0.0,
                "yield": 0.0,
                "yield_q30": 0.0,
                "quality_sum": 0.0,
            },
        )
        totals["reads"] += reads
        totals["perfect"] += perfect
        totals["one_mismatch"] += one_mismatch
        totals["yield"] += yield_bases
        totals["yield_q30"] += qm["yield_q30"]
        totals["quality_sum"] += qm["quality_sum"]

    lanes_stats: list[dict[str, str]] = []
    total_reads = 0.0
    total_yield = 0.0
    for lane, totals in lane_totals.items():
        reads = totals["reads"]
        yield_bases = totals["yield"]
        lanes_stats.append(
            {
                "Lane": lane,
                "PF Clusters": _fmt_int(reads),
                "% of thelane": _fmt_pct(100.0),
                "% Perfectbarcode": _fmt_pct(
                    (totals["perfect"] / reads * 100) if reads else 0.0
                ),
                "% One mismatchbarcode": _fmt_pct(
                    (totals["one_mismatch"] / reads * 100) if reads else 0.0
                ),
                "Yield (Mbases)": _fmt_int(yield_bases / 1_000_000),
                # No raw (pre-filter) cluster count is available from these CSVs; see
                # the docstring above for the placeholder rationale.
                "% PFClusters": _fmt_pct(100.0),
                "% >= Q30bases": _fmt_pct(
                    (totals["yield_q30"] / yield_bases * 100) if yield_bases else 0.0
                ),
                "Mean QualityScore": _fmt_pct(
                    (totals["quality_sum"] / yield_bases) if yield_bases else 0.0
                ),
            }
        )
        total_reads += reads
        total_yield += yield_bases

    flowcell_stats = {
        # Clusters (Raw) == "0": placeholder
        "Clusters (Raw)": "0",
        "Clusters(PF)": _fmt_int(total_reads),
        "Yield (MBases)": _fmt_int(total_yield / 1_000_000),
    }

    return {
        "Demultiplex_Stats": {
            "Barcode_lane_statistics": barcode_lane_statistics,
            "Flowcell_stats": flowcell_stats,
            "Lanes_stats": lanes_stats,
        }
    }


def _build_undetermined_stats(
    top_unknown_rows: list[dict[str, str]],
) -> dict[str, dict[str, int]]:
    """Group Top_Unknown_Barcodes.csv rows (all lanes) into the
    {lane: {barcode: read_count}} shape expected under the document's
    "Undetermined" field.

    Barcode keys combine index/index2 as "<index>+<index2>" (or just
    "<index>" when there is no index2). Duplicate (Lane, barcode) rows -
    which should not normally occur within a single branch - are summed.
    """
    undetermined: dict[str, dict[str, int]] = {}
    for row in top_unknown_rows:
        lane = row.get("Lane", "")
        index1 = row.get("index", "")
        index2 = row.get("index2", "")
        barcode = f"{index1}+{index2}" if index2 else index1
        reads = _parse_int(row.get("# Reads"))
        lane_bucket = undetermined.setdefault(lane, {})
        lane_bucket[barcode] = lane_bucket.get(barcode, 0) + reads
    return undetermined


#: The BioMate waif CLI, run on lanes with several settings (see _shared_lane_undetermined).
WAIF_COMMAND = ("biomate", "waif")

#: The Top_Unknown_Barcodes.csv columns waif reads.
_TOP_UNKNOWN_COLUMNS = ("Lane", "index", "index2", "# Reads")


def _run_waif(input_dir: Path) -> list[dict[str, str]]:
    """Run waif on input_dir's bcl-convert reports and return its result rows.

    Raises:
        PermanentStepError: If the CLI is missing or exits with an error.
    """
    output = input_dir / "common_undetermined.csv"
    cmd = [
        *WAIF_COMMAND,
        "--bclconvert-reports",
        "--input-path",
        str(input_dir),
        "--output-file",
        str(output),
    ]
    try:
        subprocess.run(cmd, check=True, capture_output=True, text=True)
    except FileNotFoundError as exc:
        raise PermanentStepError(
            f"waif CLI not found: {WAIF_COMMAND[0]}",
            advice="Install BioMate so that `biomate` is on the PATH.",
        ) from exc
    except subprocess.CalledProcessError as exc:
        raise PermanentStepError(
            f"waif failed (exit {exc.returncode}): {(exc.stderr or '')[-2000:]}",
            advice="Check the lane's Top_Unknown_Barcodes reports.",
        ) from exc
    return _read_csv_rows(output)


def _shared_lane_undetermined(doc: dict[str, Any]) -> dict[str, dict[str, int]]:
    """Return the Undetermined counts of every lane with several settings.

    Each settings run of a shared lane reports the reads of the lane's other
    projects as undetermined, with indexes of its own lengths, so summing the
    runs is wrong. waif keeps only the barcodes undetermined in every run.
    waif reads <Dataset>/Reports/Top_Unknown_Barcodes.csv files; they are
    written back from the stored rows, one dataset per branch, so waif sees
    exactly the reports the rest of the aggregation uses. Lanes with one
    settings run are not returned.

    Returns:
        {lane: {barcode: count}}; a shared lane with no common barcode maps
        to {}.
    """
    reports = _mapping_at(
        doc.get("demux_realm_bclconvert_reports"), "demux_realm_bclconvert_reports"
    )
    shared = {}
    for lane_key, lane in reports.items():
        where = f"demux_realm_bclconvert_reports.{lane_key}"
        lane_reports = _mapping_at(lane, where)
        if len(lane_reports) > 1:
            shared[lane_key] = {
                key: _mapping_at(report, f"{where}.{key}")
                for key, report in lane_reports.items()
            }
    if not shared:
        return {}

    with tempfile.TemporaryDirectory(prefix="shared_lane_reports_") as tmp:
        input_dir = Path(tmp)
        for lane_key, lane_reports in shared.items():
            for settings_key, report in lane_reports.items():
                csv_file = (
                    input_dir
                    / f"{lane_key}_{settings_key}"
                    / "Reports"
                    / "Top_Unknown_Barcodes.csv"
                )
                csv_file.parent.mkdir(parents=True)
                with csv_file.open("w", newline="", encoding="utf-8") as handle:
                    writer = csv.DictWriter(
                        handle,
                        fieldnames=_TOP_UNKNOWN_COLUMNS,
                        restval="",
                        extrasaction="ignore",
                    )
                    writer.writeheader()
                    writer.writerows(report.get("Top_Unknown_Barcodes") or [])
            # An empty intersection gives no rows: the lane has no undetermined
            # barcode in common rather than its summed counts.
        result: dict[str, dict[str, int]] = {
            lane_key.removeprefix("lane_"): {} for lane_key in shared
        }
        for row in _run_waif(input_dir):
            result.setdefault(row["Lane"], {})[row["Barcode"]] = _parse_int(
                row["Count"]
            )
    return result


@step
def validate_runfolder(ctx: StepContext, scenario: dict) -> StepResult:
    """Validate that the runfolder is present."""
    hpc_path = Path(scenario["hpc_runfolder_path"])
    if not hpc_path.exists():
        raise FileNotFoundError(f"HPC runfolder not found: {hpc_path}")
    if not hpc_path.is_dir():
        raise NotADirectoryError(f"HPC runfolder path is not a directory: {hpc_path}")

    logger.info(
        "Validated HPC runfolder %s.",
        hpc_path,
    )
    return StepResult(
        metrics={
            "path_validated": str(hpc_path),
        }
    )


@step
def setup_common_demux_dir(ctx: StepContext, scenario: dict) -> StepResult:
    """Create the runfolder directories shared by all branches.

    These are Demultiplexing, where symlink_fastqs links the FASTQs; its
    MultiQC_reports subdirectory, where symlink_multiqc_report links each
    branch's MultiQC report; and Samplesheets, where generate_samplesheet
    links each branch's sheet.
    """
    hpc_path = Path(scenario["hpc_runfolder_path"])
    demux_dir = hpc_path / "Demultiplexing"
    multiqc_dir = demux_dir / MULTIQC_REPORTS_DIRNAME
    samplesheets_dir = hpc_path / SAMPLESHEETS_DIRNAME
    for directory in (demux_dir, multiqc_dir, samplesheets_dir):
        directory.mkdir(exist_ok=True)
        logger.info("Created common directory %s.", directory)
    return StepResult(
        metrics={
            "demux_dir": str(demux_dir),
            "multiqc_reports_dir": str(multiqc_dir),
            "samplesheets_dir": str(samplesheets_dir),
        }
    )


@step
def clean_lane(ctx: StepContext, scenario: dict) -> StepResult:
    """Remove every earlier demultiplexing result of one lane.

    A lane is the smallest unit that is re-demultiplexed. This step's params
    carry a digest of the lane's samplesheets, so any change in the lane
    re-runs it. Each run writes a new random token to scenario's
    cleanup_token path, which every later step of the lane declares as an
    input: once the cleanup has run, their fingerprints no longer match and
    all of them run again, even when the cleanup was forced by removing its
    success marker. Without the cleanup, a sample removed from a samplesheet
    would keep its FASTQ files and links from the earlier run. See
    _remove_branch_results for what is kept.
    """
    lane_id = str(scenario["lane_id"])
    metrics = _remove_branch_results(scenario, lambda lane: lane == lane_id)
    token = Path(scenario["cleanup_token"])
    token.parent.mkdir(parents=True, exist_ok=True)
    token.write_text(f"{uuid.uuid4().hex}\n", encoding="utf-8")
    ctx.record_artifact(SimpleArtifactRef("cleanup_token", "lane"), path=token)
    logger.info("Cleaned lane %s: %s", lane_id, metrics)
    return StepResult(metrics={"lane_id": lane_id, **metrics})


@step
def prune_stale_lanes(ctx: StepContext, scenario: dict) -> StepResult:
    """Remove the earlier demultiplexing results of lanes no longer planned.

    clean_lane covers only the lanes in the plan; this covers a lane removed
    from the samplesheets altogether, whose results would otherwise stay on
    disk. Its params hold the planned lanes, so it re-runs whenever that set
    changes.
    """
    planned = {str(lane) for lane in scenario["lanes"]}
    metrics = _remove_branch_results(scenario, lambda lane: lane not in planned)
    logger.info("Pruned lanes outside %s: %s", sorted(planned), metrics)
    return StepResult(metrics=metrics)


def _save_x_flowcell(client, doc: dict, existing: dict | None, name: str):
    """Write doc to x_flowcells, updating `existing` by its _id if there is one.

    Updating by _id makes the write's own pre-fetch of _rev a primary-key GET
    instead of a second Mango query. Without an existing document there is no
    _id yet, so the doc is created via the name selector, which lets CouchDB
    assign the _id. mode="create" makes the write fail if a document with this
    name appeared since `existing` was read, rather than overwrite it with a
    doc built without its fields; the step's retry then merges into it.
    """
    if existing is not None:
        return client.save(doc, doc_id=existing["_id"], mode="update")
    return client.save(doc, selector={"name": {"$eq": name}}, mode="create")


@step
def upsert_x_flowcell_pre_demux(ctx: StepContext, scenario: dict) -> StepResult:
    """Builds the pre-demux x_flowcells document and persists it to CouchDB.

    Reads RunInfo.xml and RunParameters.xml from hpc_runfolder_path, flattens
    demux_sample_info samplesheets into samplesheet_csv (enriched with LIMS
    fields), and upserts the result into the x_flowcells database via the
    Yggdrasil DataAccess write API.

    The document is identified by its `name` field (Mango selector). If no
    matching document exists it is created; if one exists, this payload is
    merged into it: only the fields this step owns (name, RunInfo,
    RunParameters, samplesheet_csv) are overwritten, and every other field is
    kept. That includes fields written by other tools, and the demux
    results of the branches of unchanged lanes, which are reused and do not
    upload again when this step re-runs after a samplesheet change. Re-run
    lanes overwrite their own reports instead.
    """
    runfolder_path = Path(scenario["hpc_runfolder_path"])
    runfolder_id = scenario["runfolder_id"]
    samplesheets = scenario["samplesheets"]

    run_info_path = runfolder_path / RUN_INFO_XML
    run_params_path = runfolder_path / RUN_PARAMETERS_XML
    for p in (run_info_path, run_params_path):
        if not p.exists():
            raise FileNotFoundError(f"Required file missing: {p}")

    if not isinstance(samplesheets, list) or not samplesheets:
        raise ValueError("scenario['samplesheets'] must be a non-empty list.")
    for i, entry in enumerate(samplesheets):
        if not isinstance(entry, dict) or not isinstance(
            entry.get("BCLConvert_Data"), list
        ):
            raise ValueError(f"samplesheets[{i}] missing BCLConvert_Data list.")

    name = derive_xflowcell_name(runfolder_id)
    run_info = parse_run_info_xml(run_info_path)
    # <Flowcell> in RunInfo.xml is the chip serial/lot number, not the NGI flowcell ID.
    # Override with the canonical flowcell ID from the scenario.
    run_info["Flowcell"] = scenario["canonical_flowcell_id"]
    run_params = parse_run_parameters_xml(run_params_path)
    lims_lookup = build_lims_lookup(scenario.get("uploaded_lims_info", []))
    samplesheet_csv = flatten_samplesheets(
        samplesheets,
        flowcell_id=scenario["canonical_flowcell_id"],
        lims_lookup=lims_lookup,
    )
    payload = build_x_flowcell_payload(name, run_info, run_params, samplesheet_csv)

    if ctx.data is None:
        raise RuntimeError("StepContext.data (DataAccess) was not injected.")
    client = ctx.data.connection("x_flowcells_db")
    existing = client.find_one({"name": {"$eq": name}})
    updated_doc = client.clean_doc(existing) if existing else {}
    kept = sorted(key for key in updated_doc if key not in payload)
    updated_doc.update(payload)
    write_result = _save_x_flowcell(client, updated_doc, existing, name)

    logger.info(
        "x_flowcell document '%s' %s (doc_id=%s)",
        name,
        write_result.status,
        write_result.doc_id,
    )
    return StepResult(
        metrics={
            "x_flowcell_name": name,
            "samplesheet_row_count": len(samplesheet_csv),
            "kept_fields": kept,
            "write_status": write_result.status,
            "doc_id": write_result.doc_id,
        }
    )


@step
def generate_samplesheet(
    ctx: StepContext, scenario: dict, samplesheet: Annotated[Path, Out(SAMPLESHEET)]
) -> StepResult:
    """Generates and writes SampleSheet.csv from the lane-specific samplesheet payload.

    The sheet is also linked into the runfolder's Samplesheets directory under
    a name carrying the flowcell, lane and settings index (see
    samplesheet_link_name); clean_lane and prune_stale_lanes remove the link.
    """
    ss_payload = scenario["samplesheet_payload"]

    validate_lane_payload(ss_payload, expected_lane=scenario.get("lane_id"))
    ss_text = render_bcl_convert_samplesheet(ss_payload)

    # Write to the path supplied by the plan.
    samplesheet.parent.mkdir(parents=True, exist_ok=True)
    samplesheet.write_text(ss_text, encoding="utf-8")

    logger.info(
        "Wrote SampleSheet.csv (%d bytes) to %s",
        samplesheet.stat().st_size,
        samplesheet,
    )
    ctx.record_artifact(SAMPLESHEET, path=samplesheet)

    link = (
        Path(scenario["hpc_runfolder_path"])
        / SAMPLESHEETS_DIRNAME
        / samplesheet_link_name(
            scenario["canonical_flowcell_id"],
            scenario["lane_id"],
            scenario["settings_index"],
        )
    )
    _link(link, samplesheet.resolve())
    return StepResult(
        metrics={
            "samplesheet_bytes": samplesheet.stat().st_size,
            "samplesheet_link": str(link),
        }
    )


@step
def execute_demux(
    ctx: StepContext, scenario: dict, samplesheet: Annotated[Path, In(SAMPLESHEET)]
) -> StepResult:
    """Runs one Nextflow nf-core/demultiplex instance for this branch.

    There is one instance per lane/samplesheet branch: the branch's
    samplesheet is the file this branch's generate_samplesheet step wrote
    into its own work directory (see _branch_samplesheet), and Nextflow
    receives work and results directories derived from the branch tag, so
    two branches never share work directories.

    Deployment settings (pipeline, profile, common config, directory bases)
    come from the realm's JSON config; options that differ between runs
    (skip_tools) come from the demux_sample_info document via the scenario's
    ``nextflow`` entry. See demux_realm.config and demux_realm.nextflow.
    """
    runfolder_path = Path(scenario["hpc_runfolder_path"])

    try:
        run_options = parse_run_options(scenario.get("nextflow"))
    except ValueError as exc:
        raise PermanentStepError(
            f"Invalid nextflow options in scenario: {exc}",
            advice="Fix the 'nextflow' object of the demux_sample_info document.",
        ) from exc

    settings = load_realm_config().nextflow
    tag = branch_run_tag(
        scenario["canonical_flowcell_id"],
        str(scenario["lane_id"]),
        str(scenario["settings_index"]),
    )
    cmd = build_nextflow_command(
        settings,
        canonical_flowcell_id=scenario["canonical_flowcell_id"],
        lane_id=str(scenario["lane_id"]),
        settings_index=str(scenario["settings_index"]),
        samplesheet=samplesheet,
        flowcell_path=runfolder_path,
        run_options=run_options,
    )
    log_path = ctx.workdir / "nextflow_run.log"
    # Each branch launches in its own directory so its .nextflow/ session
    # state (resume history, lock) is never shared with another branch.
    launch_dir = branch_launch_dir(settings, tag)
    launch_dir.mkdir(parents=True, exist_ok=True)
    if settings.executor == "slurm":
        return _execute_on_slurm(
            ctx,
            cmd=cmd,
            log_path=log_path,
            launch_dir=launch_dir,
            settings=settings,
            tag=tag,
        )
    proc = run_nextflow(cmd, log_path, cwd=launch_dir)
    ctx.record_artifact(SimpleArtifactRef("nextflow_log", "logs"), path=log_path)

    if proc.returncode != 0:
        tail = "\n".join((proc.stdout or "").splitlines()[-20:])
        raise PermanentStepError(
            f"Nextflow exited with status {proc.returncode} (branch {tag}); "
            f"last log lines:\n{tail}",
            advice=f"Full log: {log_path}",
        )

    logger.info("Nextflow run finished (branch %s).", tag)
    return StepResult(
        metrics={
            "branch": tag,
            "executor": "local",
            "exit_status": proc.returncode,
            "work_dir": str(branch_work_dir(settings, tag)),
            "launch_dir": str(branch_launch_dir(settings, tag)),
            "outdir": str(branch_outdir(settings, tag)),
        }
    )


def _tail_lines(path: Path, n: int) -> str:
    """Return up to the last n lines of a file ('' if it is missing)."""
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""
    return "\n".join(text.splitlines()[-n:])


def _execute_on_slurm(
    ctx: StepContext,
    *,
    cmd: list[str],
    log_path: Path,
    launch_dir: Path,
    settings: NextflowSettings,
    tag: str,
) -> StepResult:
    """Run the branch's Nextflow command as an SLURM batch job.

    The batch script is written to the step's work directory (on the shared
    work volume) and submitted with sbatch via the Yggdrasil toolkit's
    SlurmJobManager; the job runs on the SLURM node, whose environment
    provides Nextflow. The step blocks until the job reaches a
    terminal state, so a failed run fails this step exactly like the local
    path does.
    """
    import asyncio

    from yggdrasil.config.session import YggSession
    from yggdrasil.toolkit.sjob_manager import SlurmManagerFactory

    script_path = ctx.workdir / "nextflow_slurm.sh"
    script_path.write_text(
        build_slurm_batch_script(
            cmd,
            job_name=slurm_job_name(tag),
            log_path=log_path,
            launch_dir=launch_dir,
            cpus=settings.sbatch_cpus,
            time=settings.sbatch_time,
            partition=settings.sbatch_partition,
            account=settings.sbatch_account,
        ),
        encoding="utf-8",
    )

    manager = SlurmManagerFactory.get_manager(is_dev=YggSession.is_dev())

    async def _submit_and_wait() -> tuple[str | None, str | None]:
        job_id = await manager.submit_job(script_path)
        if job_id is None:
            return None, None
        # One loop for submit + wait: the mock backend completes its jobs on
        # the loop that submitted them (see step_slurm_job in test_realm).
        # The explicit poll interval keeps this step snappy even where
        # main.json sets job_monitor_poll_interval high.
        final_state = await manager.wait_for_completion(job_id, poll_interval=5.0)
        return job_id, final_state

    job_id, final_state = asyncio.run(_submit_and_wait())

    if job_id is None:
        raise PermanentStepError(
            f"sbatch submission failed for branch {tag}; the job script is at "
            f"{script_path}.",
            advice="Check the SLURM cluster (scontrol ping, squeue) and the "
            "yggdrasil daemon log.",
        )

    ctx.record_artifact(SimpleArtifactRef("nextflow_log", "logs"), path=log_path)
    if final_state != "COMPLETED":
        tail = _tail_lines(log_path, 20)
        raise PermanentStepError(
            f"SLURM job {job_id} ended in state {final_state or 'UNKNOWN'} "
            f"(branch {tag}); last log lines:\n{tail}",
            advice=f"Full log: {log_path}",
        )

    logger.info("SLURM job %s finished (branch %s).", job_id, tag)
    return StepResult(
        metrics={
            "branch": tag,
            "executor": "slurm",
            "job_id": job_id,
            "final_state": final_state,
            "script": str(script_path),
            "work_dir": str(branch_work_dir(settings, tag)),
            "launch_dir": str(branch_launch_dir(settings, tag)),
            "outdir": str(branch_outdir(settings, tag)),
        }
    )


@step
def collect_results(ctx: StepContext, scenario: dict) -> StepResult:
    """Collects demultiplexing artifacts and basic metrics from the branch's results directory."""
    settings = load_realm_config().nextflow
    tag = branch_run_tag(
        scenario["canonical_flowcell_id"],
        str(scenario["lane_id"]),
        str(scenario["settings_index"]),
    )
    outdir = branch_outdir(
        settings, tag
    )  # Should be FCID/Demultiplex_lane_<n>_settings_<i>
    if not outdir.is_dir():
        raise PermanentStepError(
            f"Results directory missing: {outdir}",
            advice="Did the branch's execute_demux step succeed?",
        )

    stats_dir = _branch_reports_dir(outdir, scenario["canonical_flowcell_id"])
    if not stats_dir.is_dir():
        raise PermanentStepError(
            f"Reports directory missing: {stats_dir}",
            advice="Did the branch's execute_demux step succeed?",
        )
    demultiplex_stats = stats_dir / "Demultiplex_Stats.csv"
    quality_metrics = stats_dir / "Quality_Metrics.csv"
    top_unknown_barcodes = stats_dir / "Top_Unknown_Barcodes.csv"

    if demultiplex_stats.is_file():
        ctx.record_artifact(
            SimpleArtifactRef("demultiplex_stats", "reports"), path=demultiplex_stats
        )
    if quality_metrics.is_file():
        ctx.record_artifact(
            SimpleArtifactRef("quality_metrics", "reports"), path=quality_metrics
        )
    if top_unknown_barcodes.is_file():
        ctx.record_artifact(
            SimpleArtifactRef("top_unknown_barcodes", "reports"),
            path=top_unknown_barcodes,
        )

    scenario["demultiplexing_metadata"] = _load_demux_metadata(stats_dir)
    return StepResult(
        metrics={
            "outdir": str(outdir),
            "demultiplexing_metadata_files": list(scenario["demultiplexing_metadata"]),
        }
    )


# bcl-convert's FASTQ file name: <prefix>_S<n>[_L<lane>]_<R|I><n>_001.fastq.gz,
# where <prefix> is the Sample_Name (with --sample-name-column-enabled) or
# else the Sample_ID, and <n> the sample's number in the samplesheet.
_FASTQ_NAME = re.compile(
    r"^(?P<prefix>.+)_S(?P<number>\d+)(?:_L\d{3})?_[RI]\d_\d{3}\.fastq\.gz$"
)


def _sample_dirs(samplesheet_payload: dict) -> dict[int, tuple[str, set[str], Path]]:
    """Return each sample's number, file name prefixes and project/sample dir.

    bcl-convert numbers the samples (the S<n> of the FASTQ names) by the
    order in which each Sample_ID first appears in the samplesheet, starting
    at 1. The branch's samplesheet is rendered from samplesheet_payload's
    BCLConvert_Data rows in their order (see render_bcl_convert_samplesheet),
    so the same numbering applies here.
    """
    samples: dict[str, tuple[set[str], Path]] = {}
    for row in samplesheet_payload["BCLConvert_Data"]:
        sample_id = str(row["Sample_ID"])
        if sample_id not in samples:
            samples[sample_id] = (
                {sample_id, str(row["Sample_Name"])},
                Path(str(row["Sample_Project"])) / sample_id,
            )
    return {
        number: (sample_id, prefixes, sample_dir)
        for number, (sample_id, (prefixes, sample_dir)) in enumerate(
            samples.items(), start=1
        )
    }


def _fastq_link_path(
    demux_dir: Path,
    sample_dirs: dict[int, tuple[str, set[str], Path]],
    fastq: Path,
) -> Path:
    """Return where fastq is linked in the runfolder's Demultiplexing directory.

    Sample FASTQs are linked as demux_dir/<Sample_Project>/<Sample_ID>/<file>,
    e.g. A__Project_26_01/Sample_P12345_1001/P12345_1001_S1_L001_R1_001.fastq.gz.
    This is the layout bcl-convert writes with "--bcl-sampleproject-
    subdirectories true", but nf-core/demultiplex (from 1.7.1, which
    publishes through workflow outputs) publishes the FASTQs by file name
    only, so the project and sample are looked up in the branch's
    samplesheet (see _sample_dirs) instead of being taken from the path.
    Undetermined FASTQs belong to no project and are linked directly in
    demux_dir.

    Raises:
        PermanentStepError: If a sample FASTQ's name does not match a sample
            of the samplesheet.
    """
    if fastq.name.startswith("Undetermined"):
        return demux_dir / fastq.name
    match = _FASTQ_NAME.match(fastq.name)
    sample = sample_dirs.get(int(match["number"])) if match else None
    if match is None or sample is None or match["prefix"] not in sample[1]:
        raise PermanentStepError(
            f"FASTQ matches no sample of the samplesheet: {fastq}",
            advice=(
                "Sample FASTQs must be named <Sample_Name or Sample_ID>_S<n>_..."
                ".fastq.gz, where S<n> is the sample's number in the branch's "
                "samplesheet."
            ),
        )
    return demux_dir / sample[2] / fastq.name  # sample[2] is the sample's directory


@step
def symlink_fastqs(ctx: StepContext, scenario: dict) -> StepResult:
    """Symlinks fastq files from the branch's results directory to the common demux directory.

    When the lane has several settings runs (scenario's lane_settings_count),
    each run writes its own Undetermined FASTQs under the same file names, and
    their links would share demux_dir, so none of them is linked. Sample
    FASTQs are linked under their project and sample (see _fastq_link_path).
    """
    settings = load_realm_config().nextflow
    tag = branch_run_tag(
        scenario["canonical_flowcell_id"],
        str(scenario["lane_id"]),
        str(scenario["settings_index"]),
    )
    outdir = branch_outdir(settings, tag)
    if not outdir.is_dir():
        raise PermanentStepError(
            f"Results directory missing: {outdir}",
            advice="Did the branch's execute_demux step succeed?",
        )
    results_dir = outdir / scenario["canonical_flowcell_id"]
    fastqs = sorted(results_dir.rglob("*.fastq.gz"))
    skipped = []
    if scenario.get("lane_settings_count", 1) > 1:
        skipped = [fq for fq in fastqs if fq.name.startswith("Undetermined")]
        fastqs = [fq for fq in fastqs if fq not in skipped]
        for fq in skipped:
            logger.info("Not linking %s: the lane has several settings runs.", fq)
    demux_dir = Path(scenario["hpc_runfolder_path"]) / "Demultiplexing"
    sample_dirs = _sample_dirs(scenario["samplesheet_payload"])
    # Work out every link before creating any, so a FASTQ that matches no
    # sample leaves the demux dir untouched.
    links = [(_fastq_link_path(demux_dir, sample_dirs, fq), fq) for fq in fastqs]
    for link, fq in links:
        _link(link, fq)

    return StepResult(
        metrics={
            "symlinked_fastq_count": len(fastqs),
            "skipped_undetermined": [str(fq) for fq in skipped],
            "demux_dir": str(demux_dir),
        }
    )


@step
def symlink_multiqc_report(ctx: StepContext, scenario: dict) -> StepResult:
    """Link the branch's MultiQC report into Demultiplexing/MultiQC_reports.

    The link is named after the branch, e.g. lane_1_settings_0_multiqc_report.html,
    and points at <outdir>/multiqc/multiqc_report.html. When the branch made
    no report (e.g. multiqc is in the run's skip_tools), nothing is linked.
    clean_lane removes the link along with the branch's other links when the
    lane is re-demultiplexed (see _remove_branch_symlinks).
    """
    settings = load_realm_config().nextflow
    lane_id = str(scenario["lane_id"])
    settings_index = str(scenario["settings_index"])
    tag = branch_run_tag(scenario["canonical_flowcell_id"], lane_id, settings_index)
    outdir = branch_outdir(settings, tag)
    if not outdir.is_dir():
        raise PermanentStepError(
            f"Results directory missing: {outdir}",
            advice="Did the branch's execute_demux step succeed?",
        )
    report = outdir / "multiqc" / "multiqc_report.html"
    if not report.is_file():
        logger.warning("No MultiQC report at %s; nothing to link.", report)
        return StepResult(metrics={"multiqc_report": None, "link": None})
    demux_dir = Path(scenario["hpc_runfolder_path"]) / "Demultiplexing"
    link_name = f"lane_{lane_id}_settings_{settings_index}_multiqc_report.html"
    link = demux_dir / MULTIQC_REPORTS_DIRNAME / link_name
    _link(link, report)
    return StepResult(metrics={"multiqc_report": str(report), "link": str(link)})


@step
def upload_results(ctx: StepContext, scenario: dict) -> StepResult:
    """Fetch the current x_flowcells doc, add this branch's demux CSV metadata
    under its own entry, and save it back.

    Each lane/settings branch publishes its Demultiplex_Stats.csv,
    Quality_Metrics.csv and Top_Unknown_Barcodes.csv rows at
    demux_realm_bclconvert_reports -> lane_<lane_id> -> settings_<settings_index>.
    Only that entry is replaced (see _with_branch_report), so branches never
    overwrite each other's reports and a branch can be re-run without
    touching any other branch's results. Steps run one at a time, so no
    other branch of the plan writes the document between the read and the
    save.
    """
    logger.info("Uploading metrics to remote API...")
    if ctx.data is None:
        raise RuntimeError("StepContext.data (DataAccess) was not injected.")

    runfolder_id = scenario["runfolder_id"]
    name = derive_xflowcell_name(runfolder_id)
    metadata = scenario.get("demultiplexing_metadata")
    if metadata is None:
        settings = load_realm_config().nextflow
        tag = branch_run_tag(
            scenario["canonical_flowcell_id"],
            str(scenario["lane_id"]),
            str(scenario["settings_index"]),
        )
        outdir = branch_outdir(settings, tag)
        metadata = _load_demux_metadata(
            _branch_reports_dir(outdir, scenario["canonical_flowcell_id"])
        )

    client = ctx.data.connection("x_flowcells_db")
    existing = client.find_one({"name": {"$eq": name}})

    lane_id, settings_index = scenario["lane_id"], scenario["settings_index"]
    branch_entry = f"lane_{lane_id}/settings_{settings_index}"
    updated_doc = client.clean_doc(existing) if existing else {"name": name}
    updated_doc["demux_realm_bclconvert_reports"] = _with_branch_report(
        updated_doc, lane_id, settings_index, metadata
    )

    write_result = _save_x_flowcell(client, updated_doc, existing, name)
    logger.info(
        "Updated x_flowcell document '%s' %s (doc_id=%s)",
        name,
        write_result.status,
        write_result.doc_id,
    )
    return StepResult(
        metrics={
            "upload_status": "simulated_success",
            "x_flowcell_name": name,
            "report_entry": branch_entry,
            "demultiplexing_metadata_files": list(metadata),
            "doc_id": getattr(write_result, "doc_id", None),
        }
    )


@step
def aggregate_illumina_stats(ctx: StepContext, scenario: dict) -> StepResult:
    """Recompute the combined 'illumina' demux stats field from every branch
    already stored on the x_flowcells document, and save it back.

    This is a lane step, run once after all of the lane's branches'
    upload_results steps. It first drops the lane's reports of settings
    indices no longer planned (see _drop_superseded_reports), then reads
    every branch report under demux_realm_bclconvert_reports - including other
    lanes' reports, which may still be from an earlier run - and rebuilds
    illumina.Demultiplex_Stats from their union. That keeps the whole field correct whichever lane finishes last.
    Steps run one at a time, so lanes never write the document concurrently.
    """
    if ctx.data is None:
        raise RuntimeError("StepContext.data (DataAccess) was not injected.")

    runfolder_id = scenario["runfolder_id"]
    name = derive_xflowcell_name(runfolder_id)
    client = ctx.data.connection("x_flowcells_db")

    existing = client.find_one({"name": {"$eq": name}})
    if existing is None:
        raise PermanentStepError(
            f"x_flowcells document '{name}' not found.",
            advice="Did upsert_x_flowcell_pre_demux run for this flowcell?",
        )

    updated_doc = client.clean_doc(existing)
    superseded = _drop_superseded_reports(updated_doc, scenario)

    demux_stats_rows: list[dict[str, str]] = []
    quality_rows: list[dict[str, str]] = []
    for report in _branch_reports(updated_doc):
        demux_stats_rows.extend(report.get("Demultiplex_Stats") or [])
        quality_rows.extend(report.get("Quality_Metrics") or [])

    sample_project = {
        row["Sample_ID"]: row.get("Sample_Project", "default")
        for row in existing.get("samplesheet_csv") or []
        if row.get("Sample_ID")
    }

    illumina = _build_illumina_stats(demux_stats_rows, quality_rows, sample_project)
    updated_doc["illumina"] = illumina

    write_result = _save_x_flowcell(client, updated_doc, existing, name)
    logger.info(
        "Updated x_flowcell document '%s' illumina stats %s (doc_id=%s)",
        name,
        write_result.status,
        write_result.doc_id,
    )
    return StepResult(
        metrics={
            "x_flowcell_name": name,
            "lane_count": len(
                {row["Lane"] for row in demux_stats_rows if row.get("Lane")}
            ),
            "sample_row_count": len(demux_stats_rows),
            "removed_superseded_reports": superseded,
            "doc_id": getattr(write_result, "doc_id", None),
        }
    )


@step
def aggregate_undetermined_stats(ctx: StepContext, scenario: dict) -> StepResult:
    """Recompute the combined 'Undetermined' demux stats field from every
    branch already stored on the x_flowcells document, and save it back.

    This is a lane step with the same pattern as aggregate_illumina_stats:
    after dropping the lane's superseded reports, it reads the
    Top_Unknown_Barcodes rows of every branch report under
    demux_realm_bclconvert_reports and rebuilds Undetermined from their union,
    keyed by lane then by "<index>+<index2>" barcode with its read count.
    Lanes with several settings runs take BioMate waif's counts instead (see
    _shared_lane_undetermined).
    """
    if ctx.data is None:
        raise RuntimeError("StepContext.data (DataAccess) was not injected.")

    runfolder_id = scenario["runfolder_id"]
    name = derive_xflowcell_name(runfolder_id)
    client = ctx.data.connection("x_flowcells_db")

    existing = client.find_one({"name": {"$eq": name}})
    if existing is None:
        raise PermanentStepError(
            f"x_flowcells document '{name}' not found.",
            advice="Did upsert_x_flowcell_pre_demux run for this flowcell?",
        )

    updated_doc = client.clean_doc(existing)
    superseded = _drop_superseded_reports(updated_doc, scenario)

    top_unknown_rows: list[dict[str, str]] = []
    for report in _branch_reports(updated_doc):
        top_unknown_rows.extend(report.get("Top_Unknown_Barcodes") or [])

    undetermined = _build_undetermined_stats(top_unknown_rows)
    shared_lane_undetermined = _shared_lane_undetermined(updated_doc)
    undetermined.update(shared_lane_undetermined)
    updated_doc["Undetermined"] = undetermined

    write_result = _save_x_flowcell(client, updated_doc, existing, name)
    logger.info(
        "Updated x_flowcell document '%s' Undetermined stats %s (doc_id=%s)",
        name,
        write_result.status,
        write_result.doc_id,
    )
    return StepResult(
        metrics={
            "x_flowcell_name": name,
            "lane_count": len(undetermined),
            "barcode_row_count": len(top_unknown_rows),
            "shared_lanes": sorted(shared_lane_undetermined),
            "removed_superseded_reports": superseded,
            "doc_id": getattr(write_result, "doc_id", None),
        }
    )
