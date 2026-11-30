"""Writes the specs in sources/fmtdemo/finance: one per file format x quarantine style x schema evolution.

Run from the repo root:  venv/bin/python framework_examples/format_matrix/build_specs.py
framework_tests/test_format_matrix.py fails when the files on disk differ from what this writes,
so change the matrix here, never by hand in a spec.
"""

from __future__ import annotations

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
    return "\n".join(lines) + "\n"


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
