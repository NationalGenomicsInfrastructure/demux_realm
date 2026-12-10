import copy
import os
import shutil
import textwrap
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock

import pytest
from conftest import REAL_RUN_WAIF
from realm_support import REQUIRED_NEXTFLOW, lane_entry
from yggdrasil.flow.errors import PermanentStepError

import demux_realm.steps as realm_steps
from demux_realm.config import RealmConfig
from demux_realm.nextflow import settings_from_mapping
from demux_realm.steps import (
    aggregate_illumina_stats,
    aggregate_undetermined_stats,
    clean_lane,
    collect_results,
    generate_samplesheet,
    prune_stale_lanes,
    setup_common_demux_dir,
    symlink_fastqs,
    symlink_multiqc_report,
    upload_results,
    upsert_x_flowcell_pre_demux,
    validate_runfolder,
)
from demux_realm.utils import samplesheet_link_lane, samplesheet_link_name

# The @step decorator changes the calling convention; the original function is
# accessible via __wrapped__ for direct unit testing.
_step = upsert_x_flowcell_pre_demux.__wrapped__  # type: ignore[attr-defined]
_collect_results = collect_results.__wrapped__  # type: ignore[attr-defined]
_upload_results = upload_results.__wrapped__  # type: ignore[attr-defined]
_validate_runfolder = validate_runfolder.__wrapped__  # type: ignore[attr-defined]
_aggregate_illumina_stats = aggregate_illumina_stats.__wrapped__  # type: ignore[attr-defined]
_clean_lane = clean_lane.__wrapped__  # type: ignore[attr-defined]
_aggregate_undetermined_stats = aggregate_undetermined_stats.__wrapped__  # type: ignore[attr-defined]
_prune_stale_lanes = prune_stale_lanes.__wrapped__  # type: ignore[attr-defined]
_symlink_fastqs = symlink_fastqs.__wrapped__  # type: ignore[attr-defined]
_symlink_multiqc_report = symlink_multiqc_report.__wrapped__  # type: ignore[attr-defined]
_generate_samplesheet = generate_samplesheet.__wrapped__  # type: ignore[attr-defined]
_setup_common_demux_dir = setup_common_demux_dir.__wrapped__  # type: ignore[attr-defined]

# ---------------------------------------------------------------------------
# Shared XML content and samplesheet fixtures
# ---------------------------------------------------------------------------

_RUN_INFO_XML = textwrap.dedent("""\
    <?xml version="1.0"?>
    <RunInfo Version="7">
      <Run Id="20260312_SH01140_0005_ASC2177698-SC3" Number="5">
        <Flowcell>BXA66715-2010</Flowcell>
        <Instrument>SH01140</Instrument>
        <Date>2026-03-12T14:25:57Z</Date>
        <Reads>
          <Read Number="1" NumCycles="301" IsIndexedRead="N" IsReverseComplement="N"/>
        </Reads>
        <FlowcellLayout LaneCount="1" SurfaceCount="1" SwathCount="9" TileCount="2"/>
      </Run>
    </RunInfo>
""")

_RUN_PARAMS_XML = textwrap.dedent("""\
    <?xml version="1.0"?>
    <RunParameters>
      <InstrumentType>MiSeqi100Plus</InstrumentType>
      <InstrumentSerialNumber>SH01140</InstrumentSerialNumber>
      <RunId>20260312_SH01140_0005_ASC2177698-SC3</RunId>
      <RunCounter>5</RunCounter>
    </RunParameters>
""")

_SAMPLESHEETS = [
    {
        "lane": 1,
        "Header": {"FileFormatVersion": "2"},
        "BCLConvert_Settings": {"CreateFastqForIndexReads": "1"},
        "BCLConvert_Data": [
            {
                "Lane": "1",
                "Sample_ID": "P12345_1001",
                "Sample_Name": "P12345_1001",
                "index": "ACGTACGTAA",
                "index2": "TGCATGCATT",
                "Sample_Project": "G__Example_26_03",
            }
        ],
    }
]

_UPLOADED_LIMS_INFO = [
    {
        "lane": "1",
        "sample_name": "P12345_1001",
        "sample_ref": "Human (GRCh38)",
        "description": "G__Example_26_03",
        "control": "N",
        "recipe": "151-151",
        "operator": "Test_Operator",
    }
]


@pytest.fixture
def runfolder(tmp_path):
    rf = tmp_path / "20260312_SH01140_0005_ASC2177698-SC3"
    rf.mkdir()
    (rf / "RunInfo.xml").write_text(_RUN_INFO_XML)
    (rf / "RunParameters.xml").write_text(_RUN_PARAMS_XML)
    return rf


@pytest.fixture
def scenario(runfolder):
    return {
        "hpc_runfolder_path": str(runfolder),
        "runfolder_id": "20260312_SH01140_0005_ASC2177698-SC3",
        "canonical_flowcell_id": "SC2177698-SC3",
        "samplesheets": list(_SAMPLESHEETS),
        "uploaded_lims_info": list(_UPLOADED_LIMS_INFO),
    }


def _make_ctx(tmp_path, *, save_status="created", save_doc_id="couch-id-abc123"):
    """Return (ctx, x_flowcells_client) with a pre-configured save() mock."""
    ctx = MagicMock()
    ctx.workdir = tmp_path / "workdir"
    ctx.workdir.mkdir(exist_ok=True)

    write_result = MagicMock()
    write_result.status = save_status
    write_result.doc_id = save_doc_id

    x_flowcells_client = MagicMock()
    x_flowcells_client.find_one.return_value = None
    x_flowcells_client.clean_doc.side_effect = lambda doc: {
        k: v for k, v in doc.items() if k not in ("_id", "_rev")
    }
    x_flowcells_client.save.return_value = write_result
    ctx.data.connection.return_value = x_flowcells_client
    return ctx, x_flowcells_client


def _saved_payload(x_client):
    """Return the doc dict that was passed as the first arg to client.save()."""
    return x_client.save.call_args.args[0]


# ---------------------------------------------------------------------------
# CouchDB write — call shape
# ---------------------------------------------------------------------------


def test_step_calls_connection_with_correct_db(tmp_path, scenario):
    ctx, _ = _make_ctx(tmp_path)
    _step(ctx, scenario)
    ctx.data.connection.assert_called_once_with("x_flowcells_db")


def test_step_creates_missing_document_by_selector(tmp_path, scenario):
    ctx, x_client = _make_ctx(tmp_path)
    _step(ctx, scenario)
    x_client.save.assert_called_once()
    kwargs = x_client.save.call_args.kwargs
    assert kwargs["selector"] == {"name": {"$eq": "20260312_ASC2177698-SC3"}}
    assert kwargs["mode"] == "create"


def test_step_updates_existing_document_by_its_id(tmp_path, scenario):
    ctx, x_client = _make_ctx(tmp_path)
    x_client.find_one.return_value = {
        "_id": "doc-1",
        "_rev": "3-x",
        "name": "20260312_ASC2177698-SC3",
    }
    _step(ctx, scenario)
    assert x_client.save.call_args.kwargs == {"doc_id": "doc-1", "mode": "update"}


def test_step_payload_has_no_id_or_rev(tmp_path, scenario):
    ctx, x_client = _make_ctx(tmp_path)
    _step(ctx, scenario)
    payload = _saved_payload(x_client)
    assert "_id" not in payload
    assert "_rev" not in payload


# ---------------------------------------------------------------------------
# Payload content
# ---------------------------------------------------------------------------


def test_step_merges_into_the_existing_document(tmp_path, scenario):
    ctx, x_client = _make_ctx(tmp_path)
    x_client.find_one.return_value = {
        "_id": "doc-1",
        "_rev": "3-x",
        "name": "20260312_ASC2177698-SC3",
        "samplesheet_csv": ["stale"],
        "Json_Stats": {"x": 1},
        "legacy_field": "keep me",
        "demux_realm_bclconvert_reports": {
            "lane_1": {"settings_0": {"Demultiplex_Stats": [{"Lane": "1"}]}}
        },
        "illumina": {"Demultiplex_Stats": {}},
        "Undetermined": {"1": {}},
    }

    result = _step(ctx, scenario)

    payload = _saved_payload(x_client)
    assert payload["demux_realm_bclconvert_reports"] == {
        "lane_1": {"settings_0": {"Demultiplex_Stats": [{"Lane": "1"}]}}
    }
    assert payload["illumina"] == {"Demultiplex_Stats": {}}
    assert payload["Undetermined"] == {"1": {}}
    assert payload["Json_Stats"] == {"x": 1}
    assert payload["legacy_field"] == "keep me"
    assert payload["samplesheet_csv"] != ["stale"]
    assert payload["RunInfo"]["Flowcell"] == "SC2177698-SC3"
    assert "_id" not in payload and "_rev" not in payload
    assert result.metrics["kept_fields"] == [
        "Json_Stats",
        "Undetermined",
        "demux_realm_bclconvert_reports",
        "illumina",
        "legacy_field",
    ]


def test_step_payload_has_required_fields(tmp_path, scenario):
    ctx, x_client = _make_ctx(tmp_path)
    _step(ctx, scenario)
    payload = _saved_payload(x_client)
    assert payload["name"] == "20260312_ASC2177698-SC3"
    assert "RunInfo" in payload
    assert "RunParameters" in payload
    assert isinstance(payload["samplesheet_csv"], list)
    assert len(payload["samplesheet_csv"]) == 1


def test_step_run_info_flowcell_is_canonical_fcid(tmp_path, scenario):
    ctx, x_client = _make_ctx(tmp_path)
    _step(ctx, scenario)
    # RunInfo.xml <Flowcell> is chip lot number (BXA66715-2010); step must override
    # it with canonical_flowcell_id so the document holds the NGI flowcell ID.
    assert _saved_payload(x_client)["RunInfo"]["Flowcell"] == "SC2177698-SC3"


def test_step_samplesheet_csv_row_fields(tmp_path, scenario):
    ctx, x_client = _make_ctx(tmp_path)
    _step(ctx, scenario)
    row = _saved_payload(x_client)["samplesheet_csv"][0]
    assert row["Sample_ID"] == "P12345_1001"
    assert row["index"] == "ACGTACGTAA"
    assert row["index2"] == "TGCATGCATT"
    assert row["Sample_Project"] == "G__Example_26_03"


def test_step_samplesheet_csv_has_fcid(tmp_path, scenario):
    ctx, x_client = _make_ctx(tmp_path)
    _step(ctx, scenario)
    assert _saved_payload(x_client)["samplesheet_csv"][0]["FCID"] == "SC2177698-SC3"


def test_step_samplesheet_csv_has_lims_fields(tmp_path, scenario):
    ctx, x_client = _make_ctx(tmp_path)
    _step(ctx, scenario)
    row = _saved_payload(x_client)["samplesheet_csv"][0]
    assert row["Sample_Ref"] == "Human (GRCh38)"
    assert row["Description"] == "G__Example_26_03"
    assert row["Control"] == "N"
    assert row["Recipe"] == "151-151"
    assert row["Operator"] == "Test_Operator"


def test_step_samplesheet_csv_no_lims_when_not_provided(tmp_path, scenario):
    scenario["uploaded_lims_info"] = []
    ctx, x_client = _make_ctx(tmp_path)
    _step(ctx, scenario)
    row = _saved_payload(x_client)["samplesheet_csv"][0]
    assert "Description" not in row
    assert "Operator" not in row


# ---------------------------------------------------------------------------
# StepResult metrics
# ---------------------------------------------------------------------------


def test_step_metrics_on_create(tmp_path, scenario):
    ctx, _ = _make_ctx(tmp_path, save_status="created", save_doc_id="new-id-001")
    result = _step(ctx, scenario)
    assert result.metrics["x_flowcell_name"] == "20260312_ASC2177698-SC3"
    assert result.metrics["samplesheet_row_count"] == 1
    assert result.metrics["write_status"] == "created"
    assert result.metrics["doc_id"] == "new-id-001"


def test_step_metrics_on_update(tmp_path, scenario):
    ctx, _ = _make_ctx(tmp_path, save_status="updated", save_doc_id="existing-id-999")
    result = _step(ctx, scenario)
    assert result.metrics["write_status"] == "updated"
    assert result.metrics["doc_id"] == "existing-id-999"


# ---------------------------------------------------------------------------
# Validation errors
# ---------------------------------------------------------------------------


def test_validate_runfolder_exists(runfolder, scenario):
    ctx = MagicMock()
    result = _validate_runfolder(ctx, scenario)
    assert result.metrics["path_validated"] == str(runfolder)


def test_validate_runfolder_raises_on_missing_path(runfolder, scenario):
    ctx = MagicMock()
    scenario["hpc_runfolder_path"] = str(runfolder / "nonexistent")
    with pytest.raises(FileNotFoundError, match="HPC runfolder not found"):
        _validate_runfolder(ctx, scenario)


def test_validate_runfolder_raises_on_not_a_directory(runfolder, scenario):
    ctx = MagicMock()
    scenario["hpc_runfolder_path"] = str(runfolder / "not_a_directory")
    (runfolder / "not_a_directory").touch()
    with pytest.raises(
        NotADirectoryError, match="HPC runfolder path is not a directory"
    ):
        _validate_runfolder(ctx, scenario)


def test_step_missing_run_info_raises(tmp_path, scenario):
    ctx, _ = _make_ctx(tmp_path)
    (Path(scenario["hpc_runfolder_path"]) / "RunInfo.xml").unlink()
    with pytest.raises(FileNotFoundError):
        _step(ctx, scenario)


def test_step_missing_run_params_raises(tmp_path, scenario):
    ctx, _ = _make_ctx(tmp_path)
    (Path(scenario["hpc_runfolder_path"]) / "RunParameters.xml").unlink()
    with pytest.raises(FileNotFoundError):
        _step(ctx, scenario)


def test_step_empty_samplesheets_raises(tmp_path, scenario):
    ctx, _ = _make_ctx(tmp_path)
    scenario["samplesheets"] = []
    with pytest.raises(ValueError, match="non-empty"):
        _step(ctx, scenario)


def test_step_samplesheet_missing_bcl_data_raises(tmp_path, scenario):
    ctx, _ = _make_ctx(tmp_path)
    scenario["samplesheets"] = [{"lane": 1}]  # no BCLConvert_Data
    with pytest.raises(ValueError, match="BCLConvert_Data"):
        _step(ctx, scenario)


def test_collect_results_and_upload_results_update_x_flowcells(tmp_path, monkeypatch):
    realm_config = RealmConfig(
        hpc_base_path="",
        nextflow=settings_from_mapping(
            {**REQUIRED_NEXTFLOW, "outdir_base": str(tmp_path / "results")}
        ),
    )
    monkeypatch.setattr("demux_realm.steps.load_realm_config", lambda: realm_config)
    scenario: dict[str, Any] = {
        "canonical_flowcell_id": "SC2177698-SC3",
        "lane_id": "1",
        "settings_index": "0",
        "runfolder_id": "20260312_SH01140_0005_ASC2177698-SC3",
    }
    outdir = tmp_path / "results" / "SC2177698-SC3" / "lane_1_settings_0"
    stats_dir = outdir / "SC2177698-SC3" / "Reports"
    stats_dir.mkdir(parents=True)

    (stats_dir / "Demultiplex_Stats.csv").write_text(
        "Sample,Reads,Percent_Aligned\nP12345_1001,12345,98.2\n"
    )
    (stats_dir / "Quality_Metrics.csv").write_text(
        "Sample,Mean_Q30\nP12345_1001,92.1\n"
    )
    (stats_dir / "Top_Unknown_Barcodes.csv").write_text("Barcode,Count\nACGT,14\n")

    ctx = MagicMock()
    result = _collect_results(ctx, scenario)
    metadata = cast(
        dict[str, list[dict[str, str]]],
        scenario["demultiplexing_metadata"],
    )
    assert metadata["Demultiplex_Stats"][0]["Sample"] == "P12345_1001"
    assert set(result.metrics["demultiplexing_metadata_files"]) == {
        "Demultiplex_Stats",
        "Quality_Metrics",
        "Top_Unknown_Barcodes",
    }

    client = MagicMock()
    client.find_one.return_value = {
        "_id": "doc-123",
        "_rev": "2-abc",
        "name": "20260312_ASC2177698-SC3",
        "RunInfo": {"Id": "20260312_SH01140_0005_ASC2177698-SC3"},
    }
    client.clean_doc.side_effect = lambda doc: {
        k: v for k, v in doc.items() if k not in ("_id", "_rev")
    }
    client.save.return_value = MagicMock(status="updated", doc_id="doc-123")
    ctx.data.connection.return_value = client

    upload_result = _upload_results(ctx, scenario)
    saved_doc = client.save.call_args.args[0]
    assert "_id" not in saved_doc
    assert "_rev" not in saved_doc
    report = saved_doc["demux_realm_bclconvert_reports"]["lane_1"]["settings_0"]
    assert report["Demultiplex_Stats"][0]["Sample"] == "P12345_1001"
    assert report["Quality_Metrics"][0]["Mean_Q30"] == "92.1"
    assert report["Top_Unknown_Barcodes"][0]["Barcode"] == "ACGT"
    assert upload_result.metrics["upload_status"] == "simulated_success"
    assert upload_result.metrics["report_entry"] == "lane_1/settings_0"


def _qm_row(lane, sample, read_number, yield_, yield_q30, quality_sum):
    return {
        "Lane": lane,
        "SampleID": sample,
        "ReadNumber": read_number,
        "Yield": str(yield_),
        "YieldQ30": str(yield_q30),
        "QualityScoreSum": str(quality_sum),
    }


def test_aggregate_illumina_stats_combines_all_lanes():
    existing = {
        "_id": "doc-123",
        "_rev": "2-abc",
        "name": "20260312_ASC2177698-SC3",
        "samplesheet_csv": [
            {"Sample_ID": "Sample_P1_101", "Sample_Project": "A__Proj"},
            {"Sample_ID": "P2_201", "Sample_Project": "B__Proj"},
        ],
        "lane_1_settings_0": {
            "Demultiplex_Stats": [
                {
                    "Lane": "1",
                    "SampleID": "Sample_P1_101",
                    "Index": "AAAA+TTTT",
                    "# Reads": "1000",
                    "# Perfect Index Reads": "900",
                    "# One Mismatch Index Reads": "100",
                    "% Reads": "50.00",
                    "% Perfect Index Reads": "90.00",
                    "% One Mismatch Index Reads": "10.00",
                },
                {
                    "Lane": "1",
                    "SampleID": "Undetermined",
                    "Index": "",
                    "# Reads": "1000",
                    "# Perfect Index Reads": "1000",
                    "# One Mismatch Index Reads": "0",
                    "% Reads": "50.00",
                    "% Perfect Index Reads": "100.00",
                    "% One Mismatch Index Reads": "0.00",
                },
            ],
            "Quality_Metrics": [
                _qm_row("1", "Sample_P1_101", "1", 100_000_000, 90_000_000, 3_500_000_000),
                _qm_row("1", "Sample_P1_101", "2", 100_000_000, 85_000_000, 3_400_000_000),
                _qm_row("1", "Sample_P1_101", "I1", 999, 999, 999),
                _qm_row(
                    "1", "Undetermined", "1", 50_000_000, 20_000_000, 1_000_000_000
                ),
                _qm_row("1", "Undetermined", "2", 50_000_000, 19_000_000, 900_000_000),
            ],
        },
        "lane_2_settings_0": {
            "Demultiplex_Stats": [
                {
                    "Lane": "2",
                    "SampleID": "P2_201",
                    "Index": "CCCC+GGGG",
                    "# Reads": "500",
                    "# Perfect Index Reads": "400",
                    "# One Mismatch Index Reads": "50",
                    "% Reads": "100.00",
                    "% Perfect Index Reads": "80.00",
                    "% One Mismatch Index Reads": "10.00",
                }
            ],
            "Quality_Metrics": [
                _qm_row("2", "P2_201", "1", 50_000_000, 40_000_000, 1_500_000_000),
                _qm_row("2", "P2_201", "2", 50_000_000, 42_000_000, 1_600_000_000),
            ],
        },
    }

    # Each lane's rows are stored as that lane's settings 0 report.
    existing["demux_realm_bclconvert_reports"] = {
        "lane_1": {"settings_0": existing.pop("lane_1_settings_0")},
        "lane_2": {"settings_0": existing.pop("lane_2_settings_0")},
    }
    client = MagicMock()
    client.find_one.return_value = existing
    client.clean_doc.side_effect = lambda doc: {
        k: v for k, v in doc.items() if k not in ("_id", "_rev")
    }
    client.save.return_value = MagicMock(status="updated", doc_id="doc-123")
    ctx = MagicMock()
    ctx.data.connection.return_value = client

    scenario = {
        "runfolder_id": "20260312_SH01140_0005_ASC2177698-SC3",
        "lane_id": "1",
        "settings_indices": ["0"],
    }
    result = _aggregate_illumina_stats(ctx, scenario)

    saved_doc = client.save.call_args.args[0]
    assert "_id" not in saved_doc
    assert "_rev" not in saved_doc
    stats = saved_doc["illumina"]["Demultiplex_Stats"]
    by_sample = {row["Sample"]: row for row in stats["Barcode_lane_statistics"]}

    p1 = by_sample["P1_101"]
    assert p1["Project"] == "A__Proj"
    assert p1["PF Clusters"] == "1,000"
    assert p1["% of thelane"] == "50.00"
    assert p1["% PFClusters"] == "50.00"
    assert p1["% Perfectbarcode"] == "90.00"
    assert p1["% One mismatchbarcode"] == "10.00"
    assert p1["Yield (Mbases)"] == "200"
    assert p1["Mean QualityScore"] == "34.50"
    assert p1["% >= Q30bases"] == "87.50"

    undetermined = by_sample["Undetermined"]
    assert undetermined["Project"] == "default"
    assert undetermined["Barcode sequence"] == "unknown"
    assert undetermined["Yield (Mbases)"] == "100"

    lanes_by_id = {row["Lane"]: row for row in stats["Lanes_stats"]}
    lane1 = lanes_by_id["1"]
    assert lane1["PF Clusters"] == "2,000"
    assert lane1["% Perfectbarcode"] == "95.00"
    assert lane1["% One mismatchbarcode"] == "5.00"
    assert lane1["Yield (Mbases)"] == "300"
    assert lane1["% >= Q30bases"] == "71.33"
    assert lane1["Mean QualityScore"] == "29.33"

    lane2 = lanes_by_id["2"]
    assert lane2["PF Clusters"] == "500"
    assert lane2["% Perfectbarcode"] == "80.00"
    assert lane2["Yield (Mbases)"] == "100"

    flowcell = stats["Flowcell_stats"]
    assert flowcell["Clusters (Raw)"] == "0"  # Placeholder
    assert flowcell["Clusters(PF)"] == "2,500"
    assert flowcell["Yield (MBases)"] == "400"

    assert result.metrics["lane_count"] == 2
    assert result.metrics["sample_row_count"] == 3


def test_step_raises_when_data_not_injected(tmp_path, scenario):
    ctx, _ = _make_ctx(tmp_path)
    ctx.data = None
    with pytest.raises(RuntimeError, match="DataAccess.*not injected"):
        _step(ctx, scenario)


# ---------------------------------------------------------------------------
# Lane cleanup
# ---------------------------------------------------------------------------

_FCID = "SC2177698-SC3"
_BRANCHES = ("lane_1_settings_0", "lane_1_settings_1", "lane_2_settings_0")
_PROJECT = "A__Project_26_01"


def _fastq_name(branch: str) -> str:
    """Return bcl-convert's name for the branch's sample FASTQ (Sample_Name based)."""
    lane = branch.split("_")[1]
    return f"{branch}_S1_L00{lane}_R1_001.fastq.gz"


def _branch_fastq(results: Path, branch: str) -> Path:
    """Return the branch's sample FASTQ as nf-core/demultiplex publishes it.

    Since 1.7.1 the pipeline publishes FASTQs flat under <outdir>/<fcid>,
    without bcl-convert's project/sample directories.
    """
    return results / _FCID / branch / _FCID / _fastq_name(branch)


def _fastq_link_rel(branch: str) -> str:
    """Return where symlink_fastqs links the branch's sample FASTQ, relative to demux_dir."""
    return f"{_PROJECT}/Sample_{branch}/{_fastq_name(branch)}"


def _fastq_link(demux_dir: Path, branch: str) -> Path:
    """Return where symlink_fastqs links the branch's sample FASTQ."""
    return demux_dir / _fastq_link_rel(branch)


def _branch_payload(branch: str, extra_samples: tuple[str, ...] = ()) -> dict:
    """Return the samplesheet payload of the branch's run.

    Its first sample is the one _branch_fastq names (S1); extra_samples are
    numbered after it.
    """
    lane = branch.split("_")[1]
    return {
        "Header": {"FileFormatVersion": "2"},
        "BCLConvert_Settings": {},
        "BCLConvert_Data": [
            {
                "Lane": lane,
                "Sample_ID": f"Sample_{name}",
                "Sample_Name": name,
                "index": "ACGTACGT",
                "Sample_Project": _PROJECT,
            }
            for name in (branch, *extra_samples)
        ],
    }


def _branch_scenario(earlier_run, branch: str, **extra) -> dict:
    """Return the scenario of the branch's symlink_fastqs step."""
    _, lane, _, settings = branch.split("_")
    return {
        **earlier_run.scenario,
        "lane_id": lane,
        "settings_index": settings,
        "samplesheet_payload": _branch_payload(branch),
        **extra,
    }


def _demux_entries(demux_dir: Path) -> list[str]:
    """Return every file and link under demux_dir, relative to it."""
    return sorted(
        str(p.relative_to(demux_dir))
        for p in demux_dir.rglob("*")
        if p.is_symlink() or p.is_file()
    )


@pytest.fixture
def earlier_run(tmp_path, monkeypatch):
    """Lay out the results, work dirs, links and fields of an earlier run."""
    results, work = tmp_path / "results", tmp_path / "work"
    realm_config = RealmConfig(
        hpc_base_path="",
        nextflow=settings_from_mapping(
            {**REQUIRED_NEXTFLOW, "outdir_base": str(results), "work_base": str(work)}
        ),
    )
    monkeypatch.setattr("demux_realm.steps.load_realm_config", lambda: realm_config)
    runfolder = tmp_path / "runfolder"
    demux_dir = runfolder / "Demultiplexing"
    demux_dir.mkdir(parents=True)
    for branch in _BRANCHES:
        fastq = _branch_fastq(results, branch)
        fastq.parent.mkdir(parents=True)
        fastq.touch()
        (work / _FCID / branch / "ab").mkdir(parents=True)
        link = _fastq_link(demux_dir, branch)
        link.parent.mkdir(parents=True)
        link.symlink_to(fastq)
    # A dangling link left by a branch whose results are already gone.
    (demux_dir / "gone_R1.fastq.gz").symlink_to(
        results / _FCID / "lane_1_settings_7" / "gone_R1.fastq.gz"
    )
    (results / _FCID / "lane_1_settings_7").mkdir()
    (demux_dir / "unrelated.txt").touch()

    # Samplesheet links of every branch, of a settings index no longer
    # planned, of another flowcell, and a file that is not a link.
    samplesheets_dir = runfolder / "Samplesheets"
    samplesheets_dir.mkdir()
    for branch in (*_BRANCHES, "lane_1_settings_7"):
        sheet = tmp_path / "artifacts" / branch / "SampleSheet.csv"
        sheet.parent.mkdir(parents=True)
        sheet.touch()
        (samplesheets_dir / f"{_FCID}_{branch}_SampleSheet.csv").symlink_to(sheet)
    (samplesheets_dir / "OTHERFC_lane_1_settings_0_SampleSheet.csv").symlink_to(
        tmp_path / "artifacts" / "lane_1_settings_0" / "SampleSheet.csv"
    )
    (samplesheets_dir / f"{_FCID}_lane_1_settings_9_SampleSheet.csv").touch()

    doc = {
        "_id": "doc-123",
        "_rev": "2-abc",
        "name": "20260312_ASC2177698-SC3",
        "illumina": {"x": 1},
        "demux_realm_bclconvert_reports": {
            "lane_1": {
                "settings_0": {"Demultiplex_Stats": [{"SampleID": "L1S0"}]},
                "settings_1": {"Demultiplex_Stats": [{"SampleID": "L1S1"}]},
            },
            "lane_2": {"settings_0": {"Demultiplex_Stats": [{"SampleID": "L2S0"}]}},
        },
    }
    ctx = MagicMock()
    client = ctx.data.connection.return_value
    client.find_one.return_value = doc
    client.clean_doc.side_effect = lambda d: {
        k: v for k, v in d.items() if k not in ("_id", "_rev")
    }
    scenario = {
        "canonical_flowcell_id": _FCID,
        "runfolder_id": "20260312_SH01140_0005_ASC2177698-SC3",
        "hpc_runfolder_path": str(runfolder),
        "cleanup_token": str(tmp_path / "artifacts" / "lane_1" / "cleanup.token"),
    }
    return SimpleNamespace(
        results=results,
        work=work,
        demux_dir=demux_dir,
        samplesheets_dir=samplesheets_dir,
        ctx=ctx,
        client=client,
        scenario=scenario,
    )


def test_clean_lane_removes_only_that_lanes_results(earlier_run):
    result = _clean_lane(earlier_run.ctx, {**earlier_run.scenario, "lane_id": "1"})

    flowcell_results = earlier_run.results / _FCID
    assert sorted(p.name for p in flowcell_results.iterdir()) == ["lane_2_settings_0"]
    assert _demux_entries(earlier_run.demux_dir) == [
        _fastq_link_rel("lane_2_settings_0"),
        "unrelated.txt",
    ]
    # The emptied sample directories of lane 1 are removed too.
    assert sorted(p.name for p in (earlier_run.demux_dir / _PROJECT).iterdir()) == [
        "Sample_lane_2_settings_0"
    ]
    assert len(result.metrics["removed_symlinks"]) == 3
    # Results of settings 0, 1 and 7, and work dirs of settings 0 and 1.
    assert len(result.metrics["removed_dirs"]) == 5


def test_clean_lane_removes_only_that_lanes_samplesheet_links(earlier_run):
    result = _clean_lane(earlier_run.ctx, {**earlier_run.scenario, "lane_id": "1"})

    assert sorted(p.name for p in earlier_run.samplesheets_dir.iterdir()) == [
        "OTHERFC_lane_1_settings_0_SampleSheet.csv",
        f"{_FCID}_lane_1_settings_9_SampleSheet.csv",
        f"{_FCID}_lane_2_settings_0_SampleSheet.csv",
    ]
    assert result.metrics["removed_samplesheet_links"] == [
        str(earlier_run.samplesheets_dir / f"{_FCID}_lane_1_settings_{i}_SampleSheet.csv")
        for i in (0, 1, 7)
    ]


def test_prune_stale_lanes_removes_samplesheet_links_outside_the_plan(earlier_run):
    result = _prune_stale_lanes(
        earlier_run.ctx, {**earlier_run.scenario, "lanes": ["1"]}
    )

    assert result.metrics["removed_samplesheet_links"] == [
        str(earlier_run.samplesheets_dir / f"{_FCID}_lane_2_settings_0_SampleSheet.csv")
    ]


def test_setup_common_demux_dir_creates_the_shared_runfolder_dirs(tmp_path):
    result = _setup_common_demux_dir(
        MagicMock(), {"hpc_runfolder_path": str(tmp_path)}
    )

    assert (tmp_path / "Demultiplexing").is_dir()
    assert (tmp_path / "Demultiplexing" / "MultiQC_reports").is_dir()
    assert (tmp_path / "Samplesheets").is_dir()
    assert result.metrics["samplesheets_dir"] == str(tmp_path / "Samplesheets")


def _sheet_scenario(runfolder: Path) -> dict:
    return {
        "canonical_flowcell_id": _FCID,
        "hpc_runfolder_path": str(runfolder),
        "lane_id": "2",
        "settings_index": "1",
        "samplesheet_payload": lane_entry(2, settings_index=1),
    }


def test_generate_samplesheet_links_the_sheet_by_flowcell_lane_and_settings(
    tmp_path,
):
    runfolder = tmp_path / "runfolder"
    runfolder.mkdir()
    sheet = tmp_path / "artifacts" / "lane_2_settings_1" / "SampleSheet.csv"

    result = _generate_samplesheet(MagicMock(), _sheet_scenario(runfolder), sheet)

    link = runfolder / "Samplesheets" / f"{_FCID}_lane_2_settings_1_SampleSheet.csv"
    assert link.is_symlink()
    assert link.resolve() == sheet.resolve()
    assert result.metrics["samplesheet_link"] == str(link)


def test_generate_samplesheet_replaces_a_stale_link(tmp_path):
    runfolder = tmp_path / "runfolder"
    link = runfolder / "Samplesheets" / f"{_FCID}_lane_2_settings_1_SampleSheet.csv"
    link.parent.mkdir(parents=True)
    link.symlink_to(tmp_path / "gone" / "SampleSheet.csv")
    sheet = tmp_path / "artifacts" / "lane_2_settings_1" / "SampleSheet.csv"

    _generate_samplesheet(MagicMock(), _sheet_scenario(runfolder), sheet)

    assert link.resolve() == sheet.resolve()


@pytest.mark.parametrize(
    ("name", "lane"),
    [
        (f"{_FCID}_lane_3_settings_0_SampleSheet.csv", "3"),
        (f"{_FCID}_lane_3_settings_0_SampleSheet.csv.bak", None),
        ("OTHERFC_lane_3_settings_0_SampleSheet.csv", None),
        (f"X{_FCID}_lane_3_settings_0_SampleSheet.csv", None),
    ],
)
def test_samplesheet_link_lane_matches_only_this_flowcells_links(name, lane):
    assert samplesheet_link_lane(_FCID, name) == lane


def test_samplesheet_link_name_round_trips():
    name = samplesheet_link_name(_FCID, "4", "2")

    assert name == f"{_FCID}_lane_4_settings_2_SampleSheet.csv"
    assert samplesheet_link_lane(_FCID, name) == "4"


def test_clean_lane_writes_a_new_token_every_run(earlier_run):
    scenario = {**earlier_run.scenario, "lane_id": "1"}
    token = Path(scenario["cleanup_token"])

    _clean_lane(earlier_run.ctx, scenario)
    first = token.read_text()
    _clean_lane(earlier_run.ctx, scenario)

    assert first.strip()
    assert token.read_text() != first


def test_clean_lane_removes_work_dirs_but_keeps_x_flowcells(earlier_run):
    _clean_lane(earlier_run.ctx, {**earlier_run.scenario, "lane_id": "1"})

    assert sorted(p.name for p in (earlier_run.work / _FCID).iterdir()) == [
        "lane_2_settings_0"
    ]
    earlier_run.ctx.data.connection.assert_not_called()


def test_clean_lane_without_earlier_results_does_nothing(earlier_run):
    result = _clean_lane(earlier_run.ctx, {**earlier_run.scenario, "lane_id": "3"})

    assert result.metrics["removed_dirs"] == []
    assert result.metrics["removed_symlinks"] == []


@pytest.mark.parametrize("fcid", ["", "..", "a/b"])
def test_clean_lane_refuses_a_flowcell_id_that_is_not_one_component(
    earlier_run, fcid
):
    scenario = {**earlier_run.scenario, "lane_id": "1", "canonical_flowcell_id": fcid}

    with pytest.raises(PermanentStepError, match="Refusing"):
        _clean_lane(earlier_run.ctx, scenario)


def test_prune_stale_lanes_removes_lanes_outside_the_plan(earlier_run):
    result = _prune_stale_lanes(
        earlier_run.ctx, {**earlier_run.scenario, "lanes": ["1"]}
    )

    assert sorted(p.name for p in (earlier_run.results / _FCID).iterdir()) == [
        "lane_1_settings_0",
        "lane_1_settings_1",
        "lane_1_settings_7",
    ]
    # The project directory is removed once its last sample link is gone.
    assert _demux_entries(earlier_run.demux_dir) == [
        _fastq_link_rel("lane_1_settings_0"),
        _fastq_link_rel("lane_1_settings_1"),
        "gone_R1.fastq.gz",
        "unrelated.txt",
    ]
    assert sorted(p.name for p in (earlier_run.work / _FCID).iterdir()) == [
        "lane_1_settings_0",
        "lane_1_settings_1",
    ]
    assert result.metrics["removed_dirs"] == [
        str(earlier_run.results / _FCID / "lane_2_settings_0"),
        str(earlier_run.work / _FCID / "lane_2_settings_0"),
    ]


def test_prune_stale_lanes_keeps_every_planned_lane(earlier_run):
    result = _prune_stale_lanes(
        earlier_run.ctx, {**earlier_run.scenario, "lanes": ["1", "2"]}
    )

    assert result.metrics == {
        "removed_dirs": [],
        "removed_symlinks": [],
        "removed_samplesheet_links": [],
    }


def test_symlink_fastqs_replaces_a_dangling_link(earlier_run):
    scenario = _branch_scenario(earlier_run, "lane_1_settings_0")
    fastq = _branch_fastq(earlier_run.results, "lane_1_settings_0")
    link = _fastq_link(earlier_run.demux_dir, "lane_1_settings_0")
    link.unlink()
    link.symlink_to(earlier_run.results / "gone" / fastq.name)

    _symlink_fastqs(earlier_run.ctx, scenario)

    assert link.resolve() == fastq.resolve()


def test_symlink_fastqs_keeps_a_current_link(earlier_run):
    scenario = _branch_scenario(earlier_run, "lane_1_settings_0")
    link = _fastq_link(earlier_run.demux_dir, "lane_1_settings_0")
    before = os.readlink(link)

    _symlink_fastqs(earlier_run.ctx, scenario)

    assert os.readlink(link) == before


def _multiqc_report(results: Path, branch: str) -> Path:
    """Write the branch's MultiQC report where nf-core/demultiplex publishes it."""
    report = results / _FCID / branch / "multiqc" / "multiqc_report.html"
    report.parent.mkdir(parents=True)
    report.write_text("<html></html>")
    return report


def _multiqc_link(demux_dir: Path, branch: str) -> Path:
    return demux_dir / "MultiQC_reports" / f"{branch}_multiqc_report.html"


def test_symlink_multiqc_report_links_the_report_by_branch(earlier_run):
    report = _multiqc_report(earlier_run.results, "lane_1_settings_1")
    scenario = _branch_scenario(earlier_run, "lane_1_settings_1")

    result = _symlink_multiqc_report(earlier_run.ctx, scenario)

    link = _multiqc_link(earlier_run.demux_dir, "lane_1_settings_1")
    assert link.is_symlink()
    assert link.resolve() == report.resolve()
    assert result.metrics["link"] == str(link)


def test_symlink_multiqc_report_links_nothing_without_a_report(earlier_run):
    scenario = _branch_scenario(earlier_run, "lane_1_settings_0")

    result = _symlink_multiqc_report(earlier_run.ctx, scenario)

    assert not (earlier_run.demux_dir / "MultiQC_reports").exists()
    assert result.metrics == {"multiqc_report": None, "link": None}


def test_symlink_multiqc_report_requires_the_results_dir(earlier_run):
    scenario = _branch_scenario(earlier_run, "lane_3_settings_0")

    with pytest.raises(PermanentStepError, match="Results directory missing"):
        _symlink_multiqc_report(earlier_run.ctx, scenario)


def test_clean_lane_removes_the_lanes_multiqc_links_but_keeps_the_dir(earlier_run):
    for branch in _BRANCHES:
        _multiqc_report(earlier_run.results, branch)
        _symlink_multiqc_report(earlier_run.ctx, _branch_scenario(earlier_run, branch))
    multiqc_dir = earlier_run.demux_dir / "MultiQC_reports"

    _clean_lane(earlier_run.ctx, {**earlier_run.scenario, "lane_id": "1"})
    assert sorted(p.name for p in multiqc_dir.iterdir()) == [
        "lane_2_settings_0_multiqc_report.html"
    ]

    _clean_lane(earlier_run.ctx, {**earlier_run.scenario, "lane_id": "2"})
    # Emptied, but kept: setup_common_demux_dir created it for every branch.
    assert multiqc_dir.is_dir()
    assert not any(multiqc_dir.iterdir())


@pytest.mark.parametrize(
    "aggregate", [_aggregate_illumina_stats, _aggregate_undetermined_stats]
)
def test_lane_aggregate_drops_only_its_lanes_superseded_settings(
    earlier_run, aggregate
):
    scenario = {**earlier_run.scenario, "lane_id": "1", "settings_indices": ["0"]}

    result = aggregate(earlier_run.ctx, scenario)

    saved = earlier_run.client.save.call_args.args[0]
    assert saved["demux_realm_bclconvert_reports"] == {
        "lane_1": {"settings_0": {"Demultiplex_Stats": [{"SampleID": "L1S0"}]}},
        "lane_2": {"settings_0": {"Demultiplex_Stats": [{"SampleID": "L2S0"}]}},
    }
    assert result.metrics["removed_superseded_reports"] == ["lane_1/settings_1"]


# ---------------------------------------------------------------------------
# Branch reports never overwrite each other
# ---------------------------------------------------------------------------


class StoredXFlowcells:
    """x_flowcells client backed by one stored document.

    Reads and saves deep-copy, as a real database does, so a step can only
    keep another branch's report by carrying it over explicitly.
    """

    def __init__(self, doc=None):
        self.doc = None if doc is None else {"_id": "doc-1", "_rev": "1-x", **doc}
        self.doc = copy.deepcopy(self.doc)

    def find_one(self, selector):
        return copy.deepcopy(self.doc)

    def clean_doc(self, doc):
        return {k: v for k, v in doc.items() if k not in ("_id", "_rev")}

    def save(self, doc, **kwargs):
        assert "_id" not in doc and "_rev" not in doc
        if "doc_id" in kwargs:
            assert self.doc is not None and kwargs["doc_id"] == self.doc["_id"]
            assert kwargs["mode"] == "update"
        self.doc = {"_id": "doc-1", "_rev": "n-x", **copy.deepcopy(doc)}
        return SimpleNamespace(status="updated", doc_id="doc-1")


def _report(sample, lane):
    return {
        "Demultiplex_Stats": [{"Lane": lane, "SampleID": sample, "# Reads": "100"}],
        "Quality_Metrics": [
            {"Lane": lane, "SampleID": sample, "ReadNumber": "1", "Yield": "1000"}
        ],
        "Top_Unknown_Barcodes": [
            {"Lane": lane, "index": "GGGG", "index2": "", "# Reads": "7"}
        ],
    }


def _upload(store, lane, settings, sample):
    ctx = MagicMock()
    ctx.data.connection.return_value = store
    scenario = {
        "canonical_flowcell_id": _FCID,
        "runfolder_id": "20260312_SH01140_0005_ASC2177698-SC3",
        "lane_id": lane,
        "settings_index": settings,
        "demultiplexing_metadata": _report(sample, lane),
    }
    return _upload_results(ctx, scenario)


def _stored_samples(store):
    return {
        lane: {
            settings: report["Demultiplex_Stats"][0]["SampleID"]
            for settings, report in lanes.items()
        }
        for lane, lanes in store.doc["demux_realm_bclconvert_reports"].items()
    }


def test_uploads_of_different_branches_keep_each_others_reports():
    store = StoredXFlowcells({"name": "20260312_ASC2177698-SC3", "Json_Stats": 1})

    _upload(store, "1", "0", "A")
    _upload(store, "1", "1", "B")
    _upload(store, "2", "0", "C")

    assert _stored_samples(store) == {
        "lane_1": {"settings_0": "A", "settings_1": "B"},
        "lane_2": {"settings_0": "C"},
    }
    assert store.doc["Json_Stats"] == 1


def test_reupload_replaces_only_its_own_report():
    store = StoredXFlowcells({"name": "20260312_ASC2177698-SC3"})
    _upload(store, "1", "0", "A")
    _upload(store, "1", "1", "B")
    _upload(store, "2", "0", "C")

    _upload(store, "1", "0", "A2")

    assert _stored_samples(store) == {
        "lane_1": {"settings_0": "A2", "settings_1": "B"},
        "lane_2": {"settings_0": "C"},
    }


def test_upload_refuses_a_malformed_reports_field():
    store = StoredXFlowcells(
        {"name": "20260312_ASC2177698-SC3", "demux_realm_bclconvert_reports": []}
    )

    with pytest.raises(PermanentStepError, match="demux_realm_bclconvert_reports"):
        _upload(store, "1", "0", "A")
    assert store.doc["demux_realm_bclconvert_reports"] == []


def test_upsert_and_aggregates_keep_every_lanes_reports(tmp_path, scenario, fake_waif):
    store = StoredXFlowcells({"name": "20260312_ASC2177698-SC3"})
    _upload(store, "1", "0", "A")
    _upload(store, "1", "1", "B")
    _upload(store, "2", "0", "C")
    ctx = MagicMock()
    ctx.data.connection.return_value = store
    fake_waif.rows = [{"Lane": "1", "Barcode": "GGGG", "Count": "10"}]

    _step(ctx, scenario)
    lane_1 = {**scenario, "lane_id": "1", "settings_indices": ["0", "1"]}
    _aggregate_illumina_stats(ctx, lane_1)
    _aggregate_undetermined_stats(ctx, lane_1)

    assert _stored_samples(store) == {
        "lane_1": {"settings_0": "A", "settings_1": "B"},
        "lane_2": {"settings_0": "C"},
    }
    rows = store.doc["illumina"]["Demultiplex_Stats"]["Barcode_lane_statistics"]
    assert sorted(row["Sample"] for row in rows) == ["A", "B", "C"]
    # Lane 1 has two settings runs: waif's count, not the 7 + 7 sum.
    assert store.doc["Undetermined"] == {"1": {"GGGG": 10}, "2": {"GGGG": 7}}


# ---------------------------------------------------------------------------
# Undetermined counts of lanes with several settings runs
# ---------------------------------------------------------------------------


def _unknown(lane, *barcodes):
    """A branch report with Top_Unknown_Barcodes rows (index, index2, reads)."""
    return {
        "Top_Unknown_Barcodes": [
            {"Lane": lane, "index": i1, "index2": i2, "# Reads": reads}
            for i1, i2, reads in barcodes
        ]
    }


def _aggregate_undetermined(reports, lane_id, settings_indices):
    store = StoredXFlowcells(
        {"name": "20260312_ASC2177698-SC3", "demux_realm_bclconvert_reports": reports}
    )
    ctx = MagicMock()
    ctx.data.connection.return_value = store
    scenario = {
        "canonical_flowcell_id": _FCID,
        "runfolder_id": "20260312_SH01140_0005_ASC2177698-SC3",
        "lane_id": lane_id,
        "settings_indices": settings_indices,
    }
    result = _aggregate_undetermined_stats(ctx, scenario)
    return store.doc["Undetermined"], result


_SHARED_LANE_REPORTS = {
    "lane_1": {
        "settings_0": _unknown("1", ("GGGGGGGG", "AAAAAAAA", "100")),
        "settings_1": _unknown(
            "1", ("GGGGGG", "AAAAAA", "50"), ("CCCCCC", "TTTTTT", "1")
        ),
    },
    "lane_2": {"settings_0": _unknown("2", ("TTTT", "", "7"))},
}


def test_shared_lane_input_is_one_report_csv_per_branch(fake_waif):
    fake_waif.rows = [{"Lane": "1", "Barcode": "GGGGGG+AAAAAA", "Count": "80"}]

    undetermined, result = _aggregate_undetermined(
        _SHARED_LANE_REPORTS, "1", ["0", "1"]
    )

    header = "Lane,index,index2,# Reads\n"
    assert fake_waif.inputs == [
        {
            "lane_1_settings_0/Reports/Top_Unknown_Barcodes.csv": header
            + "1,GGGGGGGG,AAAAAAAA,100\n",
            "lane_1_settings_1/Reports/Top_Unknown_Barcodes.csv": header
            + "1,GGGGGG,AAAAAA,50\n"
            + "1,CCCCCC,TTTTTT,1\n",
        }
    ]
    # Only the shared lane takes the common counts.
    assert undetermined == {"1": {"GGGGGG+AAAAAA": 80}, "2": {"TTTT": 7}}
    assert result.metrics["shared_lanes"] == ["1"]


def test_shared_lane_without_common_barcodes_has_none(fake_waif):
    undetermined, _ = _aggregate_undetermined(_SHARED_LANE_REPORTS, "1", ["0", "1"])

    assert undetermined == {"1": {}, "2": {"TTTT": 7}}


def test_waif_does_not_run_without_shared_lanes(fake_waif):
    reports = {"lane_2": {"settings_0": _unknown("2", ("TTTT", "", "7"))}}

    undetermined, result = _aggregate_undetermined(reports, "2", ["0"])

    assert fake_waif.inputs == []
    assert undetermined == {"2": {"TTTT": 7}}
    assert result.metrics["shared_lanes"] == []


@pytest.mark.parametrize(
    ("command", "match"),
    [
        (("biomate-missing-for-test",), "waif CLI not found"),
        (("false",), "waif failed"),
    ],
)
def test_waif_cli_errors_are_permanent(monkeypatch, tmp_path, command, match):
    monkeypatch.setattr(realm_steps, "WAIF_COMMAND", command)

    with pytest.raises(PermanentStepError, match=match):
        REAL_RUN_WAIF(tmp_path)


@pytest.mark.skipif(shutil.which("biomate") is None, reason="biomate not installed")
def test_shared_lane_counts_come_from_the_real_waif_cli(monkeypatch):
    monkeypatch.setattr(realm_steps, "_run_waif", REAL_RUN_WAIF)

    undetermined, _ = _aggregate_undetermined(_SHARED_LANE_REPORTS, "1", ["0", "1"])

    # 100 and 50 after truncating to 6+6: mean 75, rounded up to 80.
    assert undetermined == {"1": {"GGGGGG+AAAAAA": 80}, "2": {"TTTT": 7}}


def test_symlink_fastqs_links_flat_published_fastqs_by_project_and_sample(
    earlier_run,
):
    branch = "lane_1_settings_0"
    branch_results = earlier_run.results / _FCID / branch / _FCID
    # A second sample of the samplesheet (S2), with both reads.
    r1 = branch_results / "other_S2_L001_R1_001.fastq.gz"
    r2 = branch_results / "other_S2_L001_R2_001.fastq.gz"
    r1.touch()
    r2.touch()
    for link in earlier_run.demux_dir.rglob("*"):
        if link.is_symlink():
            link.unlink()
    scenario = _branch_scenario(earlier_run, branch)
    scenario["samplesheet_payload"] = _branch_payload(branch, ("other",))

    result = _symlink_fastqs(earlier_run.ctx, scenario)

    other = earlier_run.demux_dir / _PROJECT / "Sample_other"
    assert (other / r1.name).resolve() == r1.resolve()
    assert (other / r2.name).resolve() == r2.resolve()
    assert _fastq_link(earlier_run.demux_dir, branch).resolve() == (
        _branch_fastq(earlier_run.results, branch).resolve()
    )
    assert result.metrics["symlinked_fastq_count"] == 3


@pytest.mark.parametrize(
    "name",
    [
        "stray_R1.fastq.gz",  # not a bcl-convert FASTQ name
        "lane_1_settings_0_S9_L001_R1_001.fastq.gz",  # no sample S9
        "someone_else_S1_L001_R1_001.fastq.gz",  # S1 is another sample
    ],
)
def test_symlink_fastqs_rejects_a_fastq_of_no_samplesheet_sample(
    earlier_run, name
):
    branch = "lane_1_settings_0"
    (earlier_run.results / _FCID / branch / _FCID / name).touch()
    before = _demux_entries(earlier_run.demux_dir)

    with pytest.raises(PermanentStepError, match="matches no sample"):
        _symlink_fastqs(earlier_run.ctx, _branch_scenario(earlier_run, branch))

    assert _demux_entries(earlier_run.demux_dir) == before


@pytest.mark.parametrize(
    ("settings_count", "undetermined_linked"), [(1, True), (2, False)]
)
def test_symlink_fastqs_links_undetermined_only_for_a_single_settings_run(
    earlier_run, settings_count, undetermined_linked
):
    branch_results = earlier_run.results / _FCID / "lane_1_settings_0" / _FCID
    undetermined = branch_results / "Undetermined_S0_L001_R1_001.fastq.gz"
    undetermined.touch()
    scenario = _branch_scenario(
        earlier_run, "lane_1_settings_0", lane_settings_count=settings_count
    )

    result = _symlink_fastqs(earlier_run.ctx, scenario)

    links = _demux_entries(earlier_run.demux_dir)
    assert _fastq_link_rel("lane_1_settings_0") in links
    # Undetermined FASTQs belong to no project, so they are linked in demux_dir.
    assert (undetermined.name in links) is undetermined_linked
    assert result.metrics["skipped_undetermined"] == (
        [] if undetermined_linked else [str(undetermined)]
    )
