import io
import re
import xml.etree.ElementTree as ET
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

# Runfolder files read by the metadata step, and files written by branch steps
# into their own work directories.
RUN_INFO_XML = "RunInfo.xml"
RUN_PARAMETERS_XML = "RunParameters.xml"
# Runfolder directory holding a link to every branch's generated samplesheet.
SAMPLESHEETS_DIRNAME = "Samplesheets"


def samplesheet_link_name(
    canonical_flowcell_id: str, lane_id: str, settings_index: str
) -> str:
    """Return the name of a branch's samplesheet link in the Samplesheets directory.

    e.g. SC2177698-SC3_lane_2_settings_0_SampleSheet.csv. The cleanup finds
    the links of a lane by this name (see samplesheet_link_lane), so the two
    must stay in step.
    """
    return (
        f"{canonical_flowcell_id}_lane_{lane_id}_settings_{settings_index}"
        "_SampleSheet.csv"
    )


def samplesheet_link_lane(canonical_flowcell_id: str, name: str) -> str | None:
    """Return the lane of a samplesheet link name of this flowcell, else None."""
    match = re.fullmatch(
        rf"{re.escape(canonical_flowcell_id)}_lane_([^_]+)_settings_[^_]+"
        r"_SampleSheet\.csv",
        name,
    )
    return match.group(1) if match else None


# Settings index of a lane's only entry when it does not name one.
DEFAULT_SETTINGS_INDEX = "0"

# Required fields on every BCLConvert_Data row.
_BCL_DATA_REQUIRED_ROW_FIELDS: tuple[str, ...] = (
    "Lane",
    "Sample_ID",
    "Sample_Name",
    "index",
    "Sample_Project",
)


def _normalize_index(value: object, *, label: str) -> str:
    """Return the decimal string of a non-negative integer identifier.

    Accepts an int (not a bool) or a string of ASCII digits, so 1, "1" and
    "01" all normalize to "1".

    Raises:
        ValueError: If value is any other type or form, or negative.
    """
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return str(value)
    if isinstance(value, str) and value.isascii() and value.isdigit():
        return str(int(value))
    raise ValueError(
        f"{label} must be a non-negative integer or a string of digits, got {value!r}."
    )


def normalize_lane_id(value: object) -> str:
    """Return the canonical lane ID, a non-negative integer as a string.

    Raises:
        ValueError: If value is not a non-negative integer or a string of digits.
    """
    return _normalize_index(value, label="lane")


def normalize_settings_index(value: object) -> str:
    """Return the canonical settings index, a non-negative integer as a string.

    Raises:
        ValueError: If value is not a non-negative integer or a string of digits.
    """
    return _normalize_index(value, label="settings_index")


@dataclass(frozen=True)
class SamplesheetBranch:
    """One validated lane/settings combination and the entry it came from.

    Attributes:
        lane_id: Canonical lane ID.
        settings_index: Canonical settings index.
        source_index: Position of the entry in demux_sample_info samplesheets.
        payload: The samplesheet entry, unmodified.
    """

    lane_id: str
    settings_index: str
    source_index: int
    payload: Mapping[str, Any]


def group_samplesheet_branches(
    samplesheets: object,
) -> tuple[list[SamplesheetBranch], list[dict[str, Any]]]:
    """Validate every samplesheet entry and resolve its lane/settings branch.

    Rules:
      - Every entry must be a mapping with a top-level ``lane`` and a payload
        that passes validate_lane_payload for that lane.
      - A lane's only entry without ``settings_index`` gets settings "0".
      - A lane with several entries needs an explicit ``settings_index`` on each.
      - No two entries may resolve to the same lane/settings pair.

    Args:
        samplesheets: demux_sample_info ``samplesheets``.

    Returns:
        The branches sorted by lane then settings index, and every issue found,
        each a dict with ``entry_index``, ``lane``, ``settings_index`` and
        ``reason``. Branches are returned only when there are no issues: any
        issue makes the whole collection unusable.
    """
    issues: list[dict[str, Any]] = []

    def report(
        index: int | None,
        reason: str,
        lane: object = None,
        settings_index: object = None,
    ) -> None:
        issues.append(
            {
                "entry_index": index,
                "lane": lane,
                "settings_index": settings_index,
                "reason": reason,
            }
        )

    if not isinstance(samplesheets, list):
        report(None, f"samplesheets must be a list, got {type(samplesheets).__name__}.")
        return [], issues
    if not samplesheets:
        report(None, "samplesheets is empty.")
        return [], issues

    # lane_id -> [(source_index, settings_index or None, entry)]
    by_lane: dict[str, list[tuple[int, str | None, Mapping[str, Any]]]] = {}
    for index, entry in enumerate(samplesheets):
        if not isinstance(entry, Mapping):
            report(index, f"entry must be a mapping, got {type(entry).__name__}.")
            continue
        if "lane" not in entry:
            report(index, "entry has no top-level 'lane'.")
            continue
        try:
            lane_id = normalize_lane_id(entry["lane"])
        except ValueError as exc:
            report(index, str(exc), lane=entry["lane"])
            continue

        raw_settings = entry.get("settings_index")
        settings_index: str | None = None
        if raw_settings is not None:
            try:
                settings_index = normalize_settings_index(raw_settings)
            except ValueError as exc:
                report(index, str(exc), lane=lane_id, settings_index=raw_settings)
                continue

        try:
            validate_lane_payload(entry, expected_lane=lane_id)
        except ValueError as exc:
            report(index, str(exc), lane=lane_id, settings_index=settings_index)
        by_lane.setdefault(lane_id, []).append((index, settings_index, entry))

    sources: dict[tuple[str, str], list[int]] = {}
    for lane_id, group in by_lane.items():
        for index, settings_index, _ in group:
            if settings_index is None:
                if len(group) > 1:
                    report(
                        index,
                        f"lane {lane_id} has {len(group)} entries, so each needs "
                        f"an explicit settings_index.",
                        lane=lane_id,
                    )
                    continue
                settings_index = DEFAULT_SETTINGS_INDEX
            sources.setdefault((lane_id, settings_index), []).append(index)

    for (lane_id, settings_index), indices in sources.items():
        if len(indices) > 1:
            for index in indices:
                others = [i for i in indices if i != index]
                report(
                    index,
                    f"lane {lane_id} / settings {settings_index} is also used by "
                    f"entries {others}.",
                    lane=lane_id,
                    settings_index=settings_index,
                )

    if issues:
        issues.sort(key=lambda i: -1 if i["entry_index"] is None else i["entry_index"])
        return [], issues

    entries = {index: entry for group in by_lane.values() for index, _, entry in group}
    branches = [
        SamplesheetBranch(lane_id, settings_index, index, entries[index])
        for (lane_id, settings_index), (index,) in sources.items()
    ]
    branches.sort(key=lambda b: (int(b.lane_id), int(b.settings_index)))
    return branches, []


def validate_lane_payload(
    lane_payload: Mapping[str, Any], expected_lane: str | None = None
) -> None:
    """Validate a single lane samplesheet payload before rendering.

    Checks:
    - Top-level required keys are present; Header and BCLConvert_Settings
      are mappings.
    - BCLConvert_Data is a non-empty list of dicts.
    - Every row contains the required row fields.
    - Optional fields (index2, OverrideCycles, BarcodeMismatchesIndex1, ...)
      are consistent: present in all rows or absent from all rows.
    - When expected_lane is given, every row's Lane normalizes to it.

    Raises:
        ValueError: on any structural or content problem.
    """
    if not isinstance(lane_payload, Mapping):
        raise ValueError(
            f"Lane payload must be a mapping, got {type(lane_payload).__name__}."
        )
    for key in ("Header", "BCLConvert_Settings", "BCLConvert_Data"):
        if key not in lane_payload:
            raise ValueError(f"Lane payload missing required key '{key}'.")
    for key in ("Header", "BCLConvert_Settings"):
        if not isinstance(lane_payload[key], Mapping):
            raise ValueError(
                f"'{key}' must be a mapping, got {type(lane_payload[key]).__name__}."
            )

    data = lane_payload["BCLConvert_Data"]
    if not isinstance(data, list):
        raise ValueError(f"BCLConvert_Data must be a list, got {type(data).__name__}.")
    if not data:
        raise ValueError("BCLConvert_Data is empty.")

    for i, row in enumerate(data):
        if not isinstance(row, dict):
            raise ValueError(f"BCLConvert_Data row {i} is not a dict.")
        missing = [f for f in _BCL_DATA_REQUIRED_ROW_FIELDS if f not in row]
        if missing:
            raise ValueError(
                f"BCLConvert_Data row {i} missing required field(s): {missing}."
            )
        if expected_lane is not None:
            try:
                row_lane = normalize_lane_id(row["Lane"])
            except ValueError as exc:
                raise ValueError(f"BCLConvert_Data row {i}: {exc}") from exc
            if row_lane != expected_lane:
                raise ValueError(
                    f"BCLConvert_Data row {i} has Lane {row['Lane']!r}, but the "
                    f"entry is for lane {expected_lane}."
                )

    # Consistency check: optional fields must be uniformly present or absent.
    # bcl-convert rejects an empty BarcodeMismatchesIndex1/2 cell on a row
    # with an index, so a missing value cannot be rendered as a blank.
    for field in _bcl_data_columns(data):
        presence = [field in row for row in data]
        if not all(presence):
            raise ValueError(
                f"BCLConvert_Data rows are inconsistent: '{field}' is present "
                f"in some rows but not all."
            )


def _bcl_data_columns(data_rows: list[dict]) -> list[str]:
    """Return the [BCLConvert_Data] columns: every field found in the rows,
    in the order first seen, so the file matches genstat's preview."""
    columns: list[str] = []
    for row in data_rows:
        columns.extend(k for k in row if k not in columns)
    return columns


def render_bcl_convert_samplesheet(lane_payload: dict) -> str:
    """Render a bcl-convert SampleSheet.csv text from a lane payload dict.

    Sections emitted (in order):
      [Header]          — key/value pairs
      [BCLConvert_Settings] — key/value pairs (source field: BCLConvert_Settings)
      [BCLConvert_Data] — CSV table

    Column order in [BCLConvert_Data]: the fields of the rows, in the order
    first seen. The rows are printed as genstat supplies them.

    Args:
        lane_payload: A validated lane payload dict.  Call validate_lane_payload
            first to get a clear error on bad input.

    Returns:
        The full samplesheet text, ready to be written to SampleSheet.csv.
    """
    buf = io.StringIO()

    def _write_kv_section(section_name: str, mapping: dict) -> None:
        buf.write(f"[{section_name}]\n")
        for k, v in mapping.items():
            buf.write(f"{k},{v}\n")

    data_rows = lane_payload["BCLConvert_Data"]
    _write_kv_section("Header", lane_payload["Header"])
    buf.write("\n")

    # The settings live in the samplesheet entry's BCLConvert_Settings field
    # (from the demux_sample_info samplesheets section).
    # bcl-convert hard-fails with "When no index is present,
    # CreateFastqForIndexReads cannot be enabled" when the setting is true
    # but no sample in the sheet carries an index. Upstream documents can be
    # inconsistent (e.g. a NoIndex project with the setting still enabled),
    # so coerce the setting to match the data.
    settings = dict(lane_payload["BCLConvert_Settings"])
    if str(settings.get("CreateFastqForIndexReads", "")).strip().lower() in (
        "true",
        "1",
    ):
        has_index = any(
            str(row.get("index", "")).strip() or str(row.get("index2", "")).strip()
            for row in data_rows
        )
        if not has_index:
            settings["CreateFastqForIndexReads"] = False
    _write_kv_section("BCLConvert_Settings", settings)
    buf.write("\n")

    # Columns from all rows, not just the first: a field set on a later row
    # only (e.g. an edited BarcodeMismatchesIndex1) must not be dropped.
    columns = _bcl_data_columns(data_rows)

    buf.write("[BCLConvert_Data]\n")
    buf.write(",".join(columns) + "\n")
    for row in data_rows:
        buf.write(",".join(str(row.get(col, "")) for col in columns) + "\n")

    return buf.getvalue()


# ---------------------------------------------------------------------------
# x_flowcells helpers
# ---------------------------------------------------------------------------

# Fields from BCLConvert_Data rows projected into samplesheet_csv.
# Sample_Ref is included as a passthrough: added to each row when present in the
# source BCLConvert_Data, omitted silently when absent.
_SAMPLESHEET_CSV_FIELDS: frozenset[str] = frozenset(
    (
        "Lane",
        "Sample_ID",
        "Sample_Name",
        "index",
        "index2",
        "Sample_Project",
        "Sample_Ref",
    )
)

# Fields sourced from demux_sample_info.uploaded_lims_info (lowercase keys) mapped
# to their samplesheet_csv output names (Title_Case keys).
_LIMS_CSV_FIELDS: dict[str, str] = {
    "sample_ref": "Sample_Ref",
    "description": "Description",
    "control": "Control",
    "recipe": "Recipe",
    "operator": "Operator",
}


def _xml_element_to_value(elem: ET.Element) -> "str | dict":
    """Recursively convert an XML element to a str (leaf) or dict (node).

    Rules:
    - No children, no attributes → stripped text content (or "" if empty).
    - No children, has attributes → attribute dict; non-empty text added under "_text".
    - Has children → dict keyed by child tag; repeated sibling tags become a list.
    """
    children = list(elem)
    if not children:
        if elem.attrib:
            attrs = dict(elem.attrib)
            text = (elem.text or "").strip()
            if text:
                attrs["_text"] = text
            return attrs
        return (elem.text or "").strip()

    result: dict = {}
    for child in children:
        val = _xml_element_to_value(child)
        if child.tag in result:
            if not isinstance(result[child.tag], list):
                result[child.tag] = [result[child.tag]]
            result[child.tag].append(val)
        else:
            result[child.tag] = val
    return result


def _normalize_run_date(raw: str) -> str:
    """Normalize a RunInfo Date value to YYMMDD.

    Handles both ISO format ('2026-03-12T14:25:57Z' → '260312') and
    already-short YYMMDD values ('260312' → '260312').
    """
    date_part = raw.split("T")[0].replace("-", "")  # "20260312" or "260312"
    if len(date_part) == 8:  # YYYYMMDD → strip century
        return date_part[2:]
    return date_part


def parse_run_info_xml(xml_path: Path) -> dict:
    """Parse RunInfo.xml and return a TACA-compatible RunInfo dict.

    Extracts: Id, Number, Flowcell, Instrument, Date (YYMMDD),
    Reads (list of attribute dicts), FlowcellLayout (attribute dict).

    Raises:
        ValueError: if the file is missing or cannot be parsed.
    """
    if not xml_path.exists():
        raise ValueError(f"RunInfo.xml not found: {xml_path}")
    try:
        tree = ET.parse(xml_path)
    except ET.ParseError as exc:
        raise ValueError(f"Failed to parse RunInfo.xml: {exc}") from exc

    root = tree.getroot()
    run_elem = root.find("Run")
    if run_elem is None:
        raise ValueError(f"No <Run> element in {xml_path}")

    result: dict = {
        "Id": run_elem.get("Id", ""),
        "Number": run_elem.get("Number", ""),
    }

    for tag in ("Flowcell", "Instrument"):
        elem = run_elem.find(tag)
        result[tag] = elem.text.strip() if (elem is not None and elem.text) else ""

    date_elem = run_elem.find("Date")
    raw_date = (date_elem.text or "").strip() if date_elem is not None else ""
    result["Date"] = _normalize_run_date(raw_date) if raw_date else ""

    reads_elem = run_elem.find("Reads")
    result["Reads"] = (
        [dict(r.attrib) for r in reads_elem.findall("Read")]
        if reads_elem is not None
        else []
    )

    layout_elem = run_elem.find("FlowcellLayout")
    result["FlowcellLayout"] = (
        dict(layout_elem.attrib) if layout_elem is not None else {}
    )

    return result


def parse_run_parameters_xml(xml_path: Path) -> dict:
    """Parse RunParameters.xml and return a full RunParameters dict.

    All direct children of the root element are included. Nested elements are
    recursively converted: leaf elements become strings, parent elements become
    dicts, and repeated sibling tags become lists.

    Raises:
        ValueError: if the file is missing or cannot be parsed.
    """
    if not xml_path.exists():
        raise ValueError(f"RunParameters.xml not found: {xml_path}")
    try:
        tree = ET.parse(xml_path)
    except ET.ParseError as exc:
        raise ValueError(f"Failed to parse RunParameters.xml: {exc}") from exc

    root = tree.getroot()
    result: dict = {}
    for child in root:
        val = _xml_element_to_value(child)
        if child.tag in result:
            if not isinstance(result[child.tag], list):
                result[child.tag] = [result[child.tag]]
            result[child.tag].append(val)
        else:
            result[child.tag] = val
    return result


def derive_xflowcell_name(runfolder_id: str) -> str:
    """Return the TACA-compatible x_flowcells name for a runfolder.

    Format: '{date}_{flowcell_id}' — first and last '_'-separated segments.
    E.g. '20260312_SH01140_0005_ASC2177698-SC3' → '20260312_ASC2177698-SC3'.

    Raises:
        ValueError: if runfolder_id has fewer than 2 '_'-separated parts.
    """
    parts = runfolder_id.split("_")
    if len(parts) < 2:
        raise ValueError(
            f"Cannot derive x_flowcells name from '{runfolder_id}': "
            f"expected at least 2 '_'-separated parts."
        )
    return f"{parts[0]}_{parts[-1]}"


def build_lims_lookup(
    uploaded_lims_info: list[dict],
) -> dict[tuple[str, str], dict]:
    """Build a (lane, sample_name) → lims_entry lookup from uploaded_lims_info.

    Both lane and sample_name are coerced to str so callers need not worry about
    int vs. string lane values.
    """
    lookup: dict[tuple[str, str], dict] = {}
    for entry in uploaded_lims_info:
        key = (str(entry.get("lane", "")), str(entry.get("sample_name", "")))
        lookup[key] = entry
    return lookup


def flatten_samplesheets(
    samplesheets: list[dict],
    flowcell_id: str = "",
    lims_lookup: dict[tuple[str, str], dict] | None = None,
) -> list[dict]:
    """Flatten demux_sample_info['samplesheets'] into an x_flowcells samplesheet_csv list.

    For each entry, iterates BCLConvert_Data rows and emits a dict with:
    - FCID prepended (when flowcell_id is provided)
    - Fields from _SAMPLESHEET_CSV_FIELDS that are present in the row
      (Lane, Sample_ID, Sample_Name, index, index2, Sample_Project, Sample_Ref)
    - Fields from _LIMS_CSV_FIELDS enriched from lims_lookup when a match is found
      (Sample_Ref, Description, Control, Recipe, Operator)
    """
    rows: list[dict] = []
    for entry in samplesheets:
        for row in entry.get("BCLConvert_Data", []):
            flat_row: dict = {}
            if flowcell_id:
                flat_row["FCID"] = flowcell_id
            flat_row.update(
                {k: v for k, v in row.items() if k in _SAMPLESHEET_CSV_FIELDS}
            )
            if lims_lookup is not None:
                key = (str(row.get("Lane", "")), str(row.get("Sample_Name", "")))
                lims_entry = lims_lookup.get(key)
                if lims_entry:
                    for lims_key, csv_key in _LIMS_CSV_FIELDS.items():
                        if lims_key in lims_entry:
                            flat_row[csv_key] = lims_entry[lims_key]
            rows.append(flat_row)
    return rows


def build_x_flowcell_payload(
    name: str,
    run_info: dict,
    run_params: dict,
    samplesheet_csv: list[dict],
) -> dict:
    """Assemble the pre-demux x_flowcells document payload (no _id/_rev).

    Fields: name, RunInfo, RunParameters, samplesheet_csv.
    Does not include run_setup or any post-demux fields.
    """
    return {
        "name": name,
        "RunInfo": run_info,
        "RunParameters": run_params,
        "samplesheet_csv": samplesheet_csv,
    }
