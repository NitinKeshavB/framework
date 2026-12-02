"""framework_examples/SPEC_GUIDE.md and the table-spec JSON schema keep up with the code.

Every value below is read from the code. Add a source kind, format, option, or allowed value and
one of these fails until the guide (and the JSON schema) say so. See the guide's section 8.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from lakeflow_framework import config, sources
from lakeflow_framework.ingestion import load_sources

ROOT = Path(__file__).resolve().parents[1]
GUIDE = (ROOT / "framework_examples" / "SPEC_GUIDE.md").read_text(encoding="utf-8")
SCHEMA = json.loads((ROOT / ".schemas" / "table-spec.v1.json").read_text(encoding="utf-8"))
INGESTION = ROOT / "framework_examples" / "ingestion"

# What a spec author writes. `path` and `external_location` are composed from other keys.
FILE_KEYS = (config._FILE_ONLY_KEYS - {"path", "external_location"}) | {"volume", "raw_path"}
SOURCE_YAML_KEYS = {
    "source_system", "domain", "owner", "kind", "raw_volume", "foreign_catalog", "engine",
    "deliveries", "run_as", "performance_target", "fetch", "defaults",
}  # fmt: skip

# Each is a set of values a spec may hold, read from the code.
VALUE_SETS = {
    "formats": config.FORMATS,
    "schema_evolution": config.SCHEMA_EVOLUTION,
    "rule actions": config.RULE_ACTIONS,
    "load types": config.LOAD_TYPES,
    "source kinds": sources.KINDS,
    "engines": sources.ENGINES,
    "triggers": sources.TRIGGERS,
    "database modes": config.DATABASE_MODES,
    "zip on_fail": config.ZIP_ON_FAIL,
    "control where": config.CONTROL_WHERE,
    "control next_run": config.NEXT_RUN,
    "control line": config.CONTROL_LINES,
    "acknowledge of": config.ACK_OF,
    "grain": tuple(config.GRAIN_FORMAT),
}
KEY_SETS = {
    "file source keys": FILE_KEYS,
    "database source keys": config._DATABASE_ONLY_KEYS,
    "zip keys": config._ZIP_KEYS,
    "control keys": config._CONTROL_KEYS,
    "acknowledge keys": config._ACK_KEYS,
    "source.yaml keys": SOURCE_YAML_KEYS,
}


def _property_names(node, found: set[str] | None = None) -> set[str]:
    found = set() if found is None else found
    if isinstance(node, dict):
        found.update(node.get("properties", {}))
        for value in node.values():
            _property_names(value, found)
    elif isinstance(node, list):
        for value in node:
            _property_names(value, found)
    return found


@pytest.mark.parametrize("label", sorted(VALUE_SETS))
def test_the_guide_names_every_allowed_value(label: str):
    missing = sorted(value for value in VALUE_SETS[label] if f"`{value}`" not in GUIDE)
    assert not missing, f"SPEC_GUIDE.md does not name these {label}: {', '.join(missing)}"


@pytest.mark.parametrize("label", sorted(KEY_SETS))
def test_the_guide_names_every_option(label: str):
    missing = sorted(key for key in KEY_SETS[label] if f"`{key}`" not in GUIDE)
    assert not missing, f"SPEC_GUIDE.md does not describe {label}: {', '.join(missing)}"


def test_the_guide_lists_the_types_a_cluster_key_cannot_have():
    missing = [name for name in config.UNCLUSTERABLE if name not in GUIDE]
    assert not missing, f"SPEC_GUIDE.md does not name uncluster-able types: {', '.join(missing)}"


def test_every_load_method_belongs_to_a_kind_the_guide_names():
    for kind in sources.LOAD_METHODS_BY_KIND:
        assert f"`{kind}`" in GUIDE, f"SPEC_GUIDE.md has no row for kind {kind}"


@pytest.mark.parametrize(
    "label",
    ["file source keys", "database source keys", "zip keys", "control keys", "acknowledge keys"],
)
def test_the_json_schema_has_every_option(label: str):
    known = _property_names(SCHEMA)
    missing = sorted(key for key in KEY_SETS[label] if key not in known)
    assert not missing, f".schemas/table-spec.v1.json lacks {label}: {', '.join(missing)}"


def test_the_backfill_guide_names_every_mode_and_job_parameter():
    from lakeflow_framework import backfill

    text = (ROOT / "framework_docs" / "BACKFILL_GUIDE.md").read_text(encoding="utf-8")
    job = (ROOT / "framework_bundle" / "resources" / "framework_ops.job.yml").read_text()
    start = job.index("framework_backfill:")
    names = [
        line.split("name:")[1].split("#")[0].strip()
        for line in job[start:].splitlines()
        if line.strip().startswith("- name:")
    ]
    assert {"table", "mode", "files", "dry_run", "confirm", "on_fail"} <= set(names)
    missing = [m for m in (*backfill.MODES, *names) if f"`{m}`" not in text]
    assert not missing, f"BACKFILL_GUIDE.md does not name: {', '.join(missing)}"


def test_every_working_kind_has_an_example_spec():
    kinds = {system.kind for system in load_sources(INGESTION)}
    working = set(sources.KINDS) - {"cloud_files"}  # frozen: validation rejects it
    assert working <= kinds, (
        f"framework_examples/ingestion has no {', '.join(sorted(working - kinds))}"
    )
