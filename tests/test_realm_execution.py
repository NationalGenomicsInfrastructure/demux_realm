"""Plans built by the realm's handler, run by the real Yggdrasil engine.

External writes are faked at the DataAccess boundary; work and event spool
directories are temporary. Runtime failures are injected by swapping a realm
step for another @step function, never through plan parameters.
"""

import asyncio
import copy
import json
import shutil
from pathlib import Path
from types import SimpleNamespace

import pytest
from demux_realm.config import realm_config_from_mapping
from demux_realm.handler import DemuxHandler
from demux_realm.recipes import (
    PRUNE_STALE_LANES,
    SETUP_COMMON_DEMUX_DIR,
    UPSERT_X_FLOWCELL,
    VALIDATE_RUNFOLDER,
)
from realm_support import (
    REALM_ID,
    REQUIRED_NEXTFLOW,
    RUN_INFO_XML_TEXT,
    RUN_PARAMETERS_XML_TEXT,
    demux_sample_info_doc,
    flowcell_status_doc,
    lane_entry,
    planning_ctx,
)

from demux_realm import handler as handler_module
from demux_realm import steps as realm_steps
from yggdrasil.core import engine as engine_module
from yggdrasil.core.engine import Engine
from yggdrasil.daemon.plan_execution import (
    DAEMON_CLAIM,
    ExecutionStatus,
    PlanExecutionCoordinator,
)
from yggdrasil.flow.events.emitter import FileSpoolEmitter
from yggdrasil.flow.model import StepResult
from yggdrasil.flow.outcomes import ExecutionOutcome, StepOutcome, TerminationReason
from yggdrasil.flow.step import step
from yggdrasil.storage import build_internal_storage
from yggdrasil.storage.plan_eligibility import is_plan_eligible
from yggdrasil.storage.sqlite import SQLiteInternalStore

SUCCEEDED = StepOutcome.SUCCEEDED
REUSED = StepOutcome.REUSED
FAILED = StepOutcome.FAILED
BLOCKED = StepOutcome.BLOCKED

RUNFOLDER_ID = "20260312_SH01140_0005_ASC2177698-SC3"
FCID = "SC2177698-SC3"
LANE_1 = [
    f"lane_1_settings_0__{stage}"
    for stage in (
        "generate_samplesheet",
        "execute_demux",
        "collect_results",
        "symlink_fastqs",
        "upload_results",
        "symlink_multiqc_report",
    )
]
LANE_2 = [step_id.replace("lane_1_", "lane_2_") for step_id in LANE_1]
CLEAN_1, CLEAN_2 = "lane_1__clean_lane", "lane_2__clean_lane"
AGGREGATES_1 = [
    "lane_1__aggregate_illumina_stats",
    "lane_1__aggregate_undetermined_stats",
]
AGGREGATES_2 = [step_id.replace("lane_1_", "lane_2_") for step_id in AGGREGATES_1]
AGGREGATES = AGGREGATES_1 + AGGREGATES_2


def failed_branch(ids: list[str]) -> dict:
    """Outcomes of a branch whose execute_demux failed."""
    generate, execute, collect, symlink, upload, multiqc = ids
    return {
        generate: SUCCEEDED,
        execute: FAILED,
        collect: BLOCKED,
        symlink: BLOCKED,
        upload: BLOCKED,
        multiqc: BLOCKED,
    }


class FakeXFlowcells:
    """Execution-phase x_flowcells_db client that records saves."""

    def __init__(self) -> None:
        self.saved: list[tuple[dict, dict]] = []
        self.error: Exception | None = None

    def find_one(self, selector):
        return None

    def clean_doc(self, doc):
        return {k: v for k, v in doc.items() if k not in ("_id", "_rev")}

    def save(self, doc: dict, **kwargs) -> SimpleNamespace:
        if self.error is not None:
            raise self.error
        self.saved.append((doc, kwargs))
        return SimpleNamespace(status="created", doc_id="xfc-1")


@pytest.fixture(autouse=True)
def x_flowcells(monkeypatch):
    """Replace every DataAccess the engine builds, so no test reads real config."""
    client = FakeXFlowcells()

    class FakeDataAccess:
        def __init__(self, realm_id, phase, cfg=None, trace_context=None):
            assert (realm_id, phase) == (REALM_ID, "execution")

        def connection(self, name):
            assert name == "x_flowcells_db"
            return client

    monkeypatch.setattr(engine_module, "DataAccess", FakeDataAccess)
    return client


@pytest.fixture
def ws(tmp_path, monkeypatch):
    monkeypatch.setattr(
        handler_module,
        "load_realm_config",
        lambda: realm_config_from_mapping({"nextflow": REQUIRED_NEXTFLOW}),
    )
    nextflow_dirs = {
        "work_base": str(tmp_path / "nf-work"),
        "outdir_base": str(tmp_path / "nf-results"),
    }
    monkeypatch.setattr(
        realm_steps,
        "load_realm_config",
        lambda: realm_config_from_mapping(
            {"nextflow": {**REQUIRED_NEXTFLOW, **nextflow_dirs}}
        ),
    )
    monkeypatch.setenv("YGG_WORK_ROOT", str(tmp_path / "work"))
    monkeypatch.setenv("YGG_EVENT_SPOOL", str(tmp_path / "spool"))
    incoming = tmp_path / "incoming"
    runfolder = incoming / RUNFOLDER_ID
    runfolder.mkdir(parents=True)
    (runfolder / "RunInfo.xml").write_text(RUN_INFO_XML_TEXT)
    (runfolder / "RunParameters.xml").write_text(RUN_PARAMETERS_XML_TEXT)
    return SimpleNamespace(
        root=tmp_path,
        incoming=incoming,
        runfolder=runfolder,
        work=tmp_path / "work",
        spool=tmp_path / "spool",
    )


async def draft_for(ws, samplesheets):
    handler = DemuxHandler()
    handler.realm_id = REALM_ID
    fc_doc = flowcell_status_doc(
        FCID, destination_path=str(ws.incoming), runfolder_id=RUNFOLDER_ID
    )
    ctx = planning_ctx(
        FCID,
        demux_doc=demux_sample_info_doc(samplesheets, FCID),
        fc_doc=fc_doc,
        scope_dir=ws.root / "scope",
    )
    (draft,) = await handler.generate_plan_drafts(
        {"source": "flowcell_status", "doc": fc_doc, "planning_ctx": ctx}
    )
    assert draft.auto_run is True
    return draft


def plan_for(ws, samplesheets):
    return asyncio.run(draft_for(ws, samplesheets)).plan


def engine_for(ws) -> Engine:
    return Engine(work_root=ws.work, emitter=FileSpoolEmitter(spool_dir=ws.spool))


def _no_op_step(name: str):
    """Build a stand-in @step that does nothing but report success."""

    @step(name=name)
    def no_op(ctx, scenario, samplesheet=None):
        return StepResult(metrics={f"{name}_stand_in": True})

    return no_op


_REAL_AGGREGATES = {
    name: getattr(realm_steps, name)
    for name in ("aggregate_illumina_stats", "aggregate_undetermined_stats")
}


class StoredXFlowcells:
    """x_flowcells client backed by one stored document, copied on every
    read and save as a real database would."""

    def __init__(self) -> None:
        self.doc: dict | None = None

    def find_one(self, selector):
        return copy.deepcopy(self.doc)

    def clean_doc(self, doc):
        return {k: v for k, v in doc.items() if k not in ("_id", "_rev")}

    def save(self, doc: dict, **kwargs) -> SimpleNamespace:
        assert "_id" not in doc and "_rev" not in doc
        if "doc_id" in kwargs:
            assert self.doc is not None and kwargs["doc_id"] == self.doc["_id"]
        self.doc = {"_id": "xfc-1", "_rev": "n-x", **copy.deepcopy(doc)}
        return SimpleNamespace(status="updated", doc_id="xfc-1")


@pytest.fixture
def stored_x_flowcells(monkeypatch):
    """Run the real uploads and aggregates against one stored document."""
    client = StoredXFlowcells()

    class StoredDataAccess:
        def __init__(self, realm_id, phase, cfg=None, trace_context=None):
            pass

        def connection(self, name):
            assert name == "x_flowcells_db"
            return client

    monkeypatch.setattr(engine_module, "DataAccess", StoredDataAccess)
    for name, real in _REAL_AGGREGATES.items():
        monkeypatch.setattr(realm_steps, name, real)
    return client


@pytest.fixture(autouse=True)
def no_external_side_effects(monkeypatch):
    """Swap the externally-effecting realm steps for no-op stand-ins.

    These tests drive the real engine against temporary directories; they
    must never launch Nextflow or read deployment result directories.
    ``instrument`` keeps working: it resolves the (already swapped) step
    from the module and records its calls.
    """
    monkeypatch.setattr(realm_steps, "execute_demux", _no_op_step("execute_demux"))
    for name in (
        "collect_results",
        "symlink_fastqs",
        "symlink_multiqc_report",
        "aggregate_illumina_stats",
        "aggregate_undetermined_stats",
    ):
        monkeypatch.setattr(realm_steps, name, _no_op_step(name))


def instrument(monkeypatch, name, calls, fail_when=None):
    """Swap a realm step for a @step that records its calls and may fail."""
    body = getattr(realm_steps, name).__wrapped__

    @step(name=name)
    def instrumented(ctx, scenario, **kwargs):
        calls.append((name, scenario.get("lane_id"), scenario.get("settings_index")))
        if fail_when is not None and fail_when(scenario):
            raise RuntimeError(f"planned failure in {name}")
        return body(ctx, scenario, **kwargs)

    monkeypatch.setattr(realm_steps, name, instrumented)


def artifact_events(spool: Path, execution_id: str) -> dict[str, dict[str, str]]:
    """Return {step_id: {artifact key: path}} from one attempt's artifact events."""
    found: dict[str, dict[str, str]] = {}
    for path in spool.rglob("*.json"):
        event = json.loads(path.read_text())
        if (
            event.get("type") == "step.artifact"
            and event.get("execution_id") == execution_id
        ):
            artifact = event["artifact"]
            found.setdefault(event["step_id"], {})[artifact["key"]] = artifact["path"]
    return found


def test_early_branch_failure_leaves_later_branch_running(ws, monkeypatch):
    calls: list = []
    instrument(
        monkeypatch, "execute_demux", calls, fail_when=lambda s: s["lane_id"] == "1"
    )
    instrument(monkeypatch, "upload_results", calls)
    plan = plan_for(ws, [lane_entry(1), lane_entry(2)])

    report = engine_for(ws).run(plan)

    assert report.termination_reason is TerminationReason.COMPLETED
    assert report.outcome is ExecutionOutcome.FAILED
    assert report.step_outcomes == {
        VALIDATE_RUNFOLDER: SUCCEEDED,
        SETUP_COMMON_DEMUX_DIR: SUCCEEDED,
        UPSERT_X_FLOWCELL: SUCCEEDED,
        **dict.fromkeys([CLEAN_1, CLEAN_2, PRUNE_STALE_LANES], SUCCEEDED),
        **failed_branch(LANE_1),
        **dict.fromkeys(LANE_2 + AGGREGATES_2, SUCCEEDED),
        **dict.fromkeys(AGGREGATES_1, BLOCKED),
    }
    assert report.direct_blockers[LANE_1[2]] == [LANE_1[1]]
    assert report.failed_ancestors[LANE_1[4]] == [LANE_1[1]]
    # Lane 1 had already failed when lane 2 went on to its upload.
    assert calls == [
        ("execute_demux", "1", "0"),
        ("execute_demux", "2", "0"),
        ("upload_results", "2", "0"),
    ]


def test_validation_failure_blocks_metadata_and_every_branch(
    ws, monkeypatch, x_flowcells
):
    instrument(monkeypatch, "validate_runfolder", [], fail_when=lambda s: True)
    plan = plan_for(ws, [lane_entry(1), lane_entry(2)])

    report = engine_for(ws).run(plan)

    assert report.outcome is ExecutionOutcome.FAILED
    assert report.step_outcomes == {
        VALIDATE_RUNFOLDER: FAILED,
        SETUP_COMMON_DEMUX_DIR: BLOCKED,
        UPSERT_X_FLOWCELL: BLOCKED,
        **dict.fromkeys(
            [CLEAN_1, CLEAN_2, *LANE_1, *LANE_2, PRUNE_STALE_LANES, *AGGREGATES],
            BLOCKED,
        ),
    }
    assert x_flowcells.saved == []


def test_metadata_failure_lets_independent_branches_finish(ws, x_flowcells):
    x_flowcells.error = RuntimeError("x_flowcells unavailable")
    plan = plan_for(ws, [lane_entry(1), lane_entry(2)])

    report = engine_for(ws).run(plan)

    assert report.termination_reason is TerminationReason.COMPLETED
    assert report.outcome is ExecutionOutcome.FAILED
    assert report.step_outcomes == {
        VALIDATE_RUNFOLDER: SUCCEEDED,
        SETUP_COMMON_DEMUX_DIR: SUCCEEDED,
        UPSERT_X_FLOWCELL: FAILED,
        **dict.fromkeys(
            [CLEAN_1, CLEAN_2, *LANE_1, *LANE_2, PRUNE_STALE_LANES], SUCCEEDED
        ),
        # The uploads write to the same unavailable database.
        LANE_1[4]: FAILED,
        LANE_2[4]: FAILED,
        **dict.fromkeys(AGGREGATES, BLOCKED),
    }


def test_required_metadata_failure_blocks_every_branch(ws, monkeypatch, x_flowcells):
    monkeypatch.setattr(
        DemuxHandler, "branch_prerequisites", (VALIDATE_RUNFOLDER, UPSERT_X_FLOWCELL)
    )
    x_flowcells.error = RuntimeError("x_flowcells unavailable")
    plan = plan_for(ws, [lane_entry(1), lane_entry(2)])

    report = engine_for(ws).run(plan)

    assert report.outcome is ExecutionOutcome.FAILED
    assert report.step_outcomes == {
        VALIDATE_RUNFOLDER: SUCCEEDED,
        SETUP_COMMON_DEMUX_DIR: SUCCEEDED,
        UPSERT_X_FLOWCELL: FAILED,
        **dict.fromkeys(
            [CLEAN_1, CLEAN_2, *LANE_1, *LANE_2, PRUNE_STALE_LANES, *AGGREGATES],
            BLOCKED,
        ),
    }
    assert report.direct_blockers[CLEAN_1] == [UPSERT_X_FLOWCELL]


def test_one_settings_branch_fails_while_its_sibling_continues(ws, monkeypatch):
    calls: list = []
    instrument(monkeypatch, "validate_runfolder", calls)
    instrument(
        monkeypatch,
        "execute_demux",
        calls,
        fail_when=lambda s: s["settings_index"] == "0",
    )
    plan = plan_for(
        ws, [lane_entry(1, settings_index=0), lane_entry(1, settings_index=1)]
    )

    report = engine_for(ws).run(plan)

    settings_1 = [step_id.replace("settings_0", "settings_1") for step_id in LANE_1]
    assert {i: report.step_outcomes[i] for i in LANE_1} == failed_branch(LANE_1)
    assert [report.step_outcomes[i] for i in settings_1] == [SUCCEEDED] * len(LANE_1)
    assert [call for call in calls if call[0] == "validate_runfolder"] == [
        ("validate_runfolder", None, None)
    ]


def test_unchanged_rerun_reuses_and_missing_output_reruns_its_producer(ws):
    plan = plan_for(ws, [lane_entry(1), lane_entry(2)])
    engine = engine_for(ws)
    step_ids = [spec.step_id for spec in plan.steps]
    plan_dir = ws.work / plan.plan_id

    first = engine.run(plan)

    assert first.outcome is ExecutionOutcome.SUCCEEDED
    assert first.step_outcomes == dict.fromkeys(step_ids, SUCCEEDED)
    artifacts = artifact_events(ws.spool, first.execution_id)
    for spec in plan.steps:
        declared = {
            key: plan_dir / spec.step_id / name for key, name in spec.outputs.items()
        }
        assert all(path.is_file() for path in declared.values())
        assert artifacts.get(spec.step_id, {}) == {
            key: str(path) for key, path in declared.items()
        }
    lane_1_sheet = Path(
        next(s for s in plan.steps if s.step_id == LANE_1[0]).outputs["samplesheet"]
    )
    assert "L1S0_1" in lane_1_sheet.read_text()
    assert "L2S0_1" not in lane_1_sheet.read_text()

    second = engine.run(plan)

    assert second.outcome is ExecutionOutcome.SUCCEEDED
    assert second.step_outcomes == dict.fromkeys(step_ids, REUSED)

    lane_1_sheet.unlink()
    third = engine.run(plan)

    assert third.step_outcomes == {
        **dict.fromkeys(step_ids, REUSED),
        LANE_1[0]: SUCCEEDED,
    }
    assert lane_1_sheet.is_file()


def _fastq_writing_demux(ws):
    """Build an execute_demux stand-in that writes one FASTQ per sample.

    It also writes bcl-convert style Reports CSVs, one row per sample, where
    upload_results reads them.
    """

    @step(name="execute_demux")
    def fake_demux(ctx, scenario, samplesheet=None):
        lane = scenario["lane_id"]
        branch = f"lane_{lane}_settings_{scenario['settings_index']}"
        outdir = ws.root / "nf-results" / FCID / branch
        reports = outdir / FCID / "Reports"
        reports.mkdir(parents=True, exist_ok=True)
        samples = [
            row["Sample_ID"]
            for row in scenario["samplesheet_payload"]["BCLConvert_Data"]
        ]
        for sample in samples:
            (outdir / f"{sample}.fastq.gz").touch()
        (reports / "Demultiplex_Stats.csv").write_text(
            "Lane,SampleID,Index,# Reads\n"
            + "".join(f"{lane},{sample},ACGTACGT-,100\n" for sample in samples)
        )
        (reports / "Quality_Metrics.csv").write_text(
            "Lane,SampleID,ReadNumber,Yield,YieldQ30,QualityScoreSum\n"
            + "".join(f"{lane},{sample},1,1000,900,30000\n" for sample in samples)
        )
        (reports / "Top_Unknown_Barcodes.csv").write_text(
            f"Lane,index,index2,# Reads\n{lane},GGGGGGGG,,{len(samples)}\n"
        )
        return StepResult()

    return fake_demux


def test_settings_change_cleans_and_reruns_its_whole_lane_only(ws, monkeypatch):
    monkeypatch.setattr(realm_steps, "execute_demux", _fastq_writing_demux(ws))
    engine = engine_for(ws)
    results = ws.root / "nf-results" / FCID
    lane_1_s1 = [step_id.replace("settings_0", "settings_1") for step_id in LANE_1]
    entries = [
        lane_entry(1, settings_index=0),
        lane_entry(1, settings_index=1, samples=["KEEP", "DROP"]),
        lane_entry(2),
    ]
    engine.run(plan_for(ws, entries))
    assert (results / "lane_1_settings_1" / "DROP.fastq.gz").is_file()
    lane_2_fastq = results / "lane_2_settings_0" / "L2S0_1.fastq.gz"
    lane_2_mtime = lane_2_fastq.stat().st_mtime_ns

    # A sample is removed from one samplesheet of lane 1.
    entries[1] = lane_entry(1, settings_index=1, samples=["KEEP"])
    report = engine.run(plan_for(ws, entries))

    assert report.outcome is ExecutionOutcome.SUCCEEDED
    for step_id in [CLEAN_1, *LANE_1, *lane_1_s1]:
        assert report.step_outcomes[step_id] is SUCCEEDED, step_id
    for step_id in AGGREGATES_1:
        assert report.step_outcomes[step_id] is SUCCEEDED, step_id
    for step_id in [CLEAN_2, *LANE_2, *AGGREGATES_2, PRUNE_STALE_LANES]:
        assert report.step_outcomes[step_id] is REUSED, step_id
    assert sorted(
        p.name for p in (results / "lane_1_settings_1").glob("*.fastq.gz")
    ) == ["KEEP.fastq.gz"]
    assert (results / "lane_1_settings_0" / "L1S0_1.fastq.gz").is_file()
    assert lane_2_fastq.stat().st_mtime_ns == lane_2_mtime


def test_forced_cleanup_reruns_every_later_step_of_its_lane(ws):
    plan = plan_for(ws, [lane_entry(1), lane_entry(2)])
    engine = engine_for(ws)
    engine.run(plan)

    # Removing the cleanup's success marker forces it to run again.
    shutil.rmtree(ws.work / plan.plan_id / CLEAN_1)
    report = engine.run(plan)

    for step_id in [CLEAN_1, *LANE_1, *AGGREGATES_1]:
        assert report.step_outcomes[step_id] is SUCCEEDED, step_id
    for step_id in [CLEAN_2, *LANE_2, *AGGREGATES_2]:
        assert report.step_outcomes[step_id] is REUSED, step_id


def _stored_reports(store) -> dict:
    """Return {lane: {settings: [sample IDs]}} from the stored reports field."""
    return {
        lane: {
            settings: [row["SampleID"] for row in report["Demultiplex_Stats"]]
            for settings, report in lanes.items()
        }
        for lane, lanes in store.doc["demux_realm_bclconvert_reports"].items()
    }


def _illumina_samples(store) -> list[str]:
    rows = store.doc["illumina"]["Demultiplex_Stats"]["Barcode_lane_statistics"]
    return sorted(row["Sample"] for row in rows)


def test_branch_reports_survive_every_other_branchs_writes(
    ws, monkeypatch, stored_x_flowcells
):
    monkeypatch.setattr(realm_steps, "execute_demux", _fastq_writing_demux(ws))
    engine = engine_for(ws)
    entries = [
        lane_entry(1, settings_index=0, samples=["A"]),
        lane_entry(1, settings_index=1, samples=["B"]),
        lane_entry(2, samples=["C"]),
    ]

    first = engine.run(plan_for(ws, entries))

    assert first.outcome is ExecutionOutcome.SUCCEEDED
    assert _stored_reports(stored_x_flowcells) == {
        "lane_1": {"settings_0": ["A"], "settings_1": ["B"]},
        "lane_2": {"settings_0": ["C"]},
    }
    assert _illumina_samples(stored_x_flowcells) == ["A", "B", "C"]
    lane_2_report = copy.deepcopy(
        stored_x_flowcells.doc["demux_realm_bclconvert_reports"]["lane_2"]
    )

    # Lane 1 loses its settings 1 group and gains a sample in settings 0.
    second = engine.run(
        plan_for(ws, [lane_entry(1, settings_index=0, samples=["A", "A2"]), entries[2]])
    )

    assert second.outcome is ExecutionOutcome.SUCCEEDED
    assert second.step_outcomes["lane_2_settings_0__upload_results"] is REUSED
    assert _stored_reports(stored_x_flowcells) == {
        "lane_1": {"settings_0": ["A", "A2"]},
        "lane_2": {"settings_0": ["C"]},
    }
    assert (
        stored_x_flowcells.doc["demux_realm_bclconvert_reports"]["lane_2"]
        == lane_2_report
    )
    assert _illumina_samples(stored_x_flowcells) == ["A", "A2", "C"]
    assert stored_x_flowcells.doc["Undetermined"] == {
        "1": {"GGGGGGGG": 2},
        "2": {"GGGGGGGG": 1},
    }


def test_removed_settings_group_leaves_no_results_behind(ws, monkeypatch):
    monkeypatch.setattr(realm_steps, "execute_demux", _fastq_writing_demux(ws))
    engine = engine_for(ws)
    results = ws.root / "nf-results" / FCID
    two_groups = [lane_entry(1, settings_index=0), lane_entry(1, settings_index=1)]
    engine.run(plan_for(ws, two_groups))
    assert (results / "lane_1_settings_1").is_dir()

    report = engine.run(plan_for(ws, two_groups[:1]))

    assert report.step_outcomes[CLEAN_1] is SUCCEEDED
    assert sorted(p.name for p in results.iterdir()) == ["lane_1_settings_0"]


def test_removed_lane_leaves_no_results_behind(ws, monkeypatch):
    monkeypatch.setattr(realm_steps, "execute_demux", _fastq_writing_demux(ws))
    engine = engine_for(ws)
    results = ws.root / "nf-results" / FCID
    engine.run(plan_for(ws, [lane_entry(1), lane_entry(2)]))

    report = engine.run(plan_for(ws, [lane_entry(1)]))

    assert report.step_outcomes[PRUNE_STALE_LANES] is SUCCEEDED
    assert report.step_outcomes[CLEAN_1] is REUSED
    assert sorted(p.name for p in results.iterdir()) == ["lane_1_settings_0"]


def test_runfolder_xml_change_reruns_only_the_metadata_update(ws, x_flowcells):
    plan = plan_for(ws, [lane_entry(1)])
    engine = engine_for(ws)
    engine.run(plan)
    (ws.runfolder / "RunParameters.xml").write_text(
        RUN_PARAMETERS_XML_TEXT.replace(
            "<RunCounter>5</RunCounter>", "<RunCounter>6</RunCounter>"
        )
    )

    report = engine.run(plan)

    assert report.step_outcomes == {
        **dict.fromkeys((spec.step_id for spec in plan.steps), REUSED),
        UPSERT_X_FLOWCELL: SUCCEEDED,
    }
    (first_doc, first_kwargs), (second_doc, _) = [
        (doc, kwargs) for doc, kwargs in x_flowcells.saved if "RunParameters" in doc
    ]
    assert first_kwargs == {
        "selector": {"name": {"$eq": "20260312_ASC2177698-SC3"}},
        "mode": "create",
    }
    assert first_doc["RunInfo"]["Flowcell"] == FCID
    assert [row["Sample_ID"] for row in first_doc["samplesheet_csv"]] == ["L1S0_1"]
    assert first_doc["RunParameters"]["RunCounter"] == "5"
    assert second_doc["RunParameters"]["RunCounter"] == "6"


@pytest.mark.asyncio
async def test_finished_failed_continuation_needs_a_new_run_request(ws, monkeypatch):
    instrument(
        monkeypatch, "execute_demux", [], fail_when=lambda s: s["lane_id"] == "1"
    )
    plan = (await draft_for(ws, [lane_entry(1), lane_entry(2)])).plan
    database = ws.root / "ygg.sqlite3"
    storage = build_internal_storage(
        {"internal_storage": {"backend": "sqlite", "sqlite": {"path": str(database)}}},
        dev_mode=True,
    )
    doc_id = storage.plans.save_plan(plan, plan.realm, plan.scope, auto_run=True)
    coordinator = PlanExecutionCoordinator(
        engine=engine_for(ws), plan_store=storage.plans
    )

    first = await coordinator.execute(doc_id, DAEMON_CLAIM)

    assert first.status is ExecutionStatus.FINALIZED
    assert first.report.termination_reason is TerminationReason.COMPLETED
    assert first.report.outcome is ExecutionOutcome.FAILED
    doc = storage.plans.fetch_plan(doc_id)
    assert doc["status"] == "approved"
    assert doc["executed_run_token"] == doc["run_token"] == 0
    assert doc["last_finalized_execution"]["outcome"] == "failed"
    assert not is_plan_eligible(doc)
    again = await coordinator.execute(doc_id, DAEMON_CLAIM)
    assert again.status is ExecutionStatus.NOT_ELIGIBLE

    # An operator's rerun request: a higher run_token, written at the read revision.
    doc["run_token"] += 1
    SQLiteInternalStore(database).put_document(
        "plans", doc_id, doc, bump_plan_seq=True, expected_rev=doc["_rev"]
    )
    rerun = await coordinator.execute(doc_id, DAEMON_CLAIM)

    assert rerun.status is ExecutionStatus.FINALIZED
    assert rerun.report.step_outcomes == {
        VALIDATE_RUNFOLDER: REUSED,
        SETUP_COMMON_DEMUX_DIR: REUSED,
        UPSERT_X_FLOWCELL: REUSED,
        **dict.fromkeys([CLEAN_1, CLEAN_2, PRUNE_STALE_LANES], REUSED),
        **failed_branch(LANE_1),
        LANE_1[0]: REUSED,
        **dict.fromkeys(LANE_2 + AGGREGATES_2, REUSED),
        **dict.fromkeys(AGGREGATES_1, BLOCKED),
    }
    assert storage.plans.fetch_plan(doc_id)["executed_run_token"] == 1
