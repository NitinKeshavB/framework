"""Writes the specs in sources/fmtdemo/finance: one per file format x quarantine style x schema evolution.

Run from the repo root:  venv/bin/python framework_examples/format_matrix/build_specs.py
framework_tests/test_format_matrix.py fails when the files on disk differ from what this writes,
so change the matrix here, never by hand in a spec.
"""

from __future__ import annotations

import re
from pathlib import Path

OUT = Path(__file__).resolve().parent / "sources" / "fmtdemo" / "finance"

# format -> (source lines, columns, glob). Fixed width has no add_new_columns: the framework refuses
# it, because a new fixed-width column needs a start and a length.
STRING_AMOUNT = [("record_id", "string"), ("amount", "decimal(18,2)")]
FORMATS = {
    "csv": {
        "source": ["format: csv", 'delimiter: ","', "header: true"],
        "columns": STRING_AMOUNT,
        "glob": "*.csv",
        "rules": None,
        "evolution": ["rescue", "add_new_columns", "fail", "none"],
    },
    "text": {
        "source": ["format: text"],
        "columns": [("value", "string")],
        "glob": "*.txt",
        "rules": [
            ("value_present", "value IS NOT NULL AND length(trim(value)) > 0"),
            ("value_not_too_long", "length(value) <= 200"),
        ],
        "evolution": ["rescue", "fail", "none"],  # one column: nothing for add_new_columns to add
    },
    "fixed_width": {
        "source": [
            "format: fixed_width",
            "fixed_columns:",
            "  - {name: record_id, start: 1, length: 6}",
            "  - {name: amount, start: 7, length: 10}",
        ],
        "columns": STRING_AMOUNT,
        "glob": "*.txt",
        "rules": None,
        "evolution": ["rescue", "fail", "none"],
    },
    "parquet": {
        "source": ["format: parquet"],
        "columns": STRING_AMOUNT,
        "glob": "*.parquet",
        "rules": None,
        "evolution": ["rescue", "add_new_columns", "fail", "none"],
    },
    "avro": {
        "source": ["format: avro"],
        "columns": STRING_AMOUNT,
        "glob": "*.avro",
        "rules": None,
        "evolution": ["rescue", "add_new_columns", "fail", "none"],
    },
    "excel": {
        "source": ["format: excel", "header_rows: 1", "data_address: \"'Sheet1'!A1\""],
        "columns": STRING_AMOUNT,
        "glob": "*.xlsx",
        "rules": None,
        "evolution": ["rescue", "add_new_columns", "fail", "none"],
    },
}
DEFAULT_RULES = [
    ("record_id_present", "record_id IS NOT NULL AND length(trim(record_id)) > 0"),
    ("amount_not_negative", "amount >= 0"),
]
SHORT = {"rescue": "rescue", "add_new_columns": "addcols", "fail": "fail", "none": "none"}

# quarantine style -> (what the spec says, the lines it adds). Rules are filled in per format.
STYLES = {
    "noquar": "no rules and no quarantine block: no quarantine table; a bad value loads with a warning",
    "quarblock": "a quarantine block and no rules: the table exists; only the framework's own checks use it",
    "rules_quar": "rules, default action: a failing row goes to <bronze>_qrntn, good rows load",
    "rules_drop": "rules, on_fail drop: a failing row is kept nowhere and counted in rows_dropped",
    "rules_warn": "rules, on_fail warn: a failing row loads; the file shows WARNING",
    "rules_fail": "rules, on_fail fail: one bad row blocks its whole file; bad rows go to quarantine",
    "rules_mixed": "rules with their own on_fail: the first quarantines, the second blocks the file",
}


def _spec(fmt: str, style: str, evolution: str) -> str:
    plan = FORMATS[fmt]
    rules = plan["rules"] or DEFAULT_RULES
    name = f"fmtdemo_{fmt}_{style}_{SHORT[evolution]}"
    lines = [
        f"# {fmt} files; {STYLES[style]}.",
        f"# schema_evolution: {evolution}. A column the file has and the table does not:",
        "#   "
        + {
            "rescue": "kept in _rescued_data, the row loads, the file shows WARNING.",
            "add_new_columns": "becomes a column (as text until declared), the file shows WARNING.",
            "fail": "stops the file: FAILED 'schema drift', and it is moved to _failed.",
            "none": "ignored.",
        }[evolution],
        f"pipeline_id: {name}",
        "domain: finance",
        "data_domain: format_matrix",
        "team: finance_squad",
        "technical_owner: fmtdemo.owner@jll.com",
        "layer: bronze",
        "job_name: fmtdemo_daily",
        "delivery: daily",
        "requested_by: finance",
        "data:",
        "  classification: internal",
        "",
        "source:",
        f"  raw_path: {fmt}_{style}_{SHORT[evolution]}/",
        *(f"  {line}" for line in plan["source"]),
        f'  path_glob: "{plan["glob"]}"',
        f"  schema_evolution: {evolution}",
        "",
        "raw_to_bronze:",
        f"  bronze: {{schema: fmtdemo_bronze, table: {fmt}_{style}_{SHORT[evolution]}}}",
        "  columns:",
        *(f'    - {{name: {col}, type: "{typ}"}}' for col, typ in plan["columns"]),
    ]
    if style.startswith("rules"):
        lines.append("  rules:")
        for index, (rule, expression) in enumerate(rules):
            extra = ""
            if style == "rules_mixed":
                extra = ", on_fail: quarantine" if index == 0 else ", on_fail: fail"
            lines.append(f'    - {{name: {rule}, expression: "{expression}"{extra}}}')
        action = {"rules_drop": "drop", "rules_warn": "warn", "rules_fail": "fail"}.get(style)
        if action:
            lines.append(f"  on_fail: {action}")
    if style in ("quarblock", "rules_fail", "rules_mixed"):
        lines += ["", "quarantine: {schema: fmtdemo_quarantine}"]
    return "\n".join(_annotate(lines, fmt)) + "\n"


NOTES = {
    0: {
        "pipeline_id": "REQUIRED. Starts with the source system name (fmtdemo_); unique; letters, digits, _",
        "domain": "REQUIRED. Inherited from source.yaml when omitted. Identifier",
        "data_domain": "REQUIRED. Identifier",
        "team": "REQUIRED. Inherited from the folder or source.yaml when omitted. Identifier",
        "technical_owner": "REQUIRED. Inherited from the source owner when omitted. Email",
        "layer": "optional. bronze (the only layer)",
        "job_name": "optional. Must be <source_system>_<delivery>, or leave out",
        "delivery": "REQUIRED when source.yaml has more than one delivery. A name under deliveries",
        "requested_by": "optional. Must equal the folder the spec is in (finance/)",
        "data": "REQUIRED. classification is required; pii is optional",
        "source": "REQUIRED. The files: format and its settings",
        "raw_to_bronze": "REQUIRED section: bronze, columns, rules, on_fail, load_type, primary_keys...",
        "quarantine": "optional {schema, table, description}. Omitted: no quarantine unless rules exist",
    },
    2: {
        "classification": "REQUIRED. internal | confidential | highly_confidential",
        "raw_path": "optional. Folder inside the volume the files are read from; omitted: the volume itself",
        "format": "REQUIRED. csv | delimited | text | fixed_width | json | parquet | avro | excel",
        "delimiter": "REQUIRED for csv and delimited. At most 3 characters, no quote",
        "header": "optional. true (default) | false",
        "fixed_columns": "REQUIRED for fixed_width. Each: name, start (from 1), length",
        "header_rows": "REQUIRED for excel. 0 | 1",
        "data_address": "REQUIRED for excel. Sheet and first cell",
        "path_glob": "optional. File name pattern: * and ? only (a glob, not a regex). No [ ] { } or /",
        "schema_evolution": "optional. rescue (default) | add_new_columns | fail | none. Not add_new_columns for fixed_width or text",
        "bronze": "optional {schema, table, cluster_by}. Defaults: <source>_bronze, the pipeline_id, no cluster_by (max 4)",
        "columns": "optional list. Each: name REQUIRED, type (default string), description, classification, pii",
        "rules": "optional list. Each: name REQUIRED (unique), expression REQUIRED (true for a good row), on_fail, enabled",
        "on_fail": "optional. quarantine (default) | drop | warn | fail. Needs rules; not also on a rule",
    },
}
BARE = {"data", "source", "raw_to_bronze", "columns", "rules", "fixed_columns"}
_LINE = re.compile(r"^(?P<indent> *)(?P<key>[a-z_]+):(?P<rest>.*)$")
_WIDTH = 44
_CSV_QUOTE = [
    "quote: \" | ' | none | double | single. Omit and the reader keeps its default",
    "escape: one character, or none (\"\" or '' writes the quote twice)",
    "escape_any: true | false (default false). That character escapes the next character",
]
_TEXT_QUOTE = [
    "quote: \" | ' | none | double | single. Splits a control or inline recon line",
    "escape: one character, or none (\"\" or '' writes the quote twice)",
    "escape_any: true | false (default false). The bronze line stays as written",
]
_STORED_QUOTE = [
    "quote, escape, escape_any: refused. parquet, avro, and excel already hold the value",
]
_QUOTE_NOTES = {
    "csv": _CSV_QUOTE,
    "text": _TEXT_QUOTE,
    "fixed_width": _TEXT_QUOTE,
    "parquet": _STORED_QUOTE,
    "avro": _STORED_QUOTE,
    "excel": _STORED_QUOTE,
}


def _annotate(lines: list[str], fmt: str) -> list[str]:
    """A comment on each field: its allowed values and whether it is required."""

    out: list[str] = []
    for line in lines:
        found = _LINE.match(line)
        note = found and NOTES.get(len(found["indent"]), {}).get(found["key"])
        if note and (found["rest"].strip() or found["key"] in BARE):
            # two spaces at least: a # with none is part of a plain value, not a comment
            line = f"{line.ljust(_WIDTH - 2)}  # {note}"
        out.append(line)
        if found and found["key"] == "schema_evolution" and len(found["indent"]) == 2:
            unset = [
                *_QUOTE_NOTES[fmt],
                "volume: a volume of the raw schema",
                "expect_file: true | false (default true on a schedule)",
                "max_files_per_trigger: integer > 0",
                "file_events: true | false (default false)",
            ]
            if fmt == "csv":
                unset.append("infer_schema: typed | strings (only with no declared columns)")
            if fmt in ("text", "fixed_width"):
                unset.append("header: true | false (default true)")
            unset.append("zip: {glob, members, control}; see framework_examples/zip_formats")
            out += ["  # optional, not set here:", *(f"  #   {item}" for item in unset)]
    out += [
        "",
        "# optional under raw_to_bronze, not set here:",
        "#   load_type: append (default) | scd1 | scd2 | full_refresh. A zip table must be append",
        "#   primary_keys, watermark_column: REQUIRED for scd1 and scd2",
        "#   delete_when: scd1 only. A SQL condition; a matching row is flagged _is_deleted",
        "#   bronze.cluster_by: up to 4 columns; _ingest_timestamp is always first",
    ]
    return out


def matrix() -> dict[str, str]:
    return {
        f"fmtdemo_{fmt}_{style}_{SHORT[evolution]}.yaml": _spec(fmt, style, evolution)
        for fmt, plan in FORMATS.items()
        for style in STYLES
        for evolution in plan["evolution"]
    }


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    for stale in OUT.glob("fmtdemo_*.yaml"):
        stale.unlink()
    files = matrix()
    for file_name, text in files.items():
        (OUT / file_name).write_text(text, encoding="utf-8", newline="\n")
    print(f"wrote {len(files)} specs to {OUT}")
