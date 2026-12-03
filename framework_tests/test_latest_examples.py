"""framework_examples/latest_examples: one valid spec for each way a file can arrive."""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from lakeflow_framework.config import validate_configs
from lakeflow_framework.ingestion import BUILD_DIR, generate

EXAMPLES = Path(__file__).resolve().parents[1] / "framework_examples" / "latest_examples"
SPECS = EXAMPLES / "sources" / "latest" / "finance"


def _configs() -> dict[str, object]:
    configs = validate_configs(sorted(SPECS.glob("latest_*.yaml")), catalog="framework_dev")
    return {config.pipeline_id.removeprefix("latest_"): config for config in configs}


def test_every_example_is_valid_and_the_readme_lists_each_one():
    configs = _configs()
    assert len(configs) == len(list(SPECS.glob("latest_*.yaml"))) == 18
    readme = (EXAMPLES / "README.md").read_text(encoding="utf-8")
    missing = sorted(path.name for path in SPECS.glob("latest_*.yaml") if path.name not in readme)
    assert not missing, f"README.md does not list: {', '.join(missing)}"


def test_every_example_generates(tmp_path):
    shutil.copytree(EXAMPLES, tmp_path / "project")
    generate(tmp_path / "project")
    built = {path.name for path in (tmp_path / "project" / BUILD_DIR / "manifests").glob("*.json")}
    assert len(built) == 18


def test_a_regular_file_has_only_the_common_settings():
    config = _configs()["regular_file"]

    assert config.zip is None and config.path_glob == "SALES_*.csv"


def test_a_regular_file_with_an_ok_adds_acknowledge_and_nothing_else():
    config = _configs()["regular_file_ok"]

    assert config.zip is not None and not config.zip.packed
    assert config.zip.glob == "SALES_*.csv"
    assert config.zip.acknowledge.wait.total_seconds() == 7200
    assert config.zip.acknowledge.suffix == ".OK" and config.zip.control.where == "none"


def test_a_footer_recon_line_gives_count_business_date_and_name():
    control = _configs()["regular_file_footer_recon_ok"].zip.control

    assert (control.where, control.line, control.count, control.date) == ("inline", "last", 3, 2)
    assert (control.name, control.name_value) == (1, "SALES FEED")


def test_a_header_recon_line_gives_count_sum_and_a_date_with_a_time():
    control = _configs()["regular_file_header_recon_ok"].zip.control

    assert (control.line, control.count, control.sum, control.date) == ("first", 8, 10, 12)
    assert control.sum_column == "amount" and control.date_format == "yyyy-MM-dd-HH.mm.ss"


def test_an_acknowledgement_may_end_in_something_other_than_ok():
    config = _configs()["regular_file_custom_ok"]

    assert config.zip.acknowledge.suffix == ".done"


@pytest.mark.parametrize(
    ("name", "where", "acknowledged", "of"),
    [
        ("zip", "none", False, None),
        ("zip_control_file", "file", False, None),
        ("zip_control_file_ctl_ok", "file", True, "control"),
        ("zip_ok", "none", True, "delivery"),
        ("zip_footer_recon_ok", "inline", True, "delivery"),
    ],
)
def test_each_zip_example_is_a_zip_with_the_recon_and_acknowledgement_its_title_says(
    name, where, acknowledged, of
):
    zipped = _configs()[name].zip

    assert zipped.packed and zipped.glob.endswith(".zip")
    assert zipped.control.where == where
    assert (zipped.acknowledge is not None) is acknowledged
    if acknowledged:
        assert zipped.acknowledge.of == of


def test_the_control_file_zip_pairs_files_by_token_and_takes_the_business_date_from_the_control():
    zipped = _configs()["zip_control_file"].zip

    assert "{token}" in zipped.members and "{token}" in zipped.control.file
    assert zipped.on_fail == "block_zip" and zipped.control.date == "DLV_DATE"


def test_the_guide_has_the_four_cases_and_the_examples_say_where_they_are():
    guide = (EXAMPLES.parent / "SPEC_GUIDE.md").read_text(encoding="utf-8")

    assert "the file section in four cases" in guide
    assert "latest_examples" in (EXAMPLES.parent / "README.md").read_text(encoding="utf-8")


FORMATS = ("csv", "delimited", "text", "fixed_width", "json", "parquet", "avro", "excel")


def test_there_is_one_regular_file_spec_for_every_file_format():
    found = {
        config.file_format: config
        for name, config in _configs().items()
        if name.startswith("format_")
    }

    assert set(found) == set(FORMATS)
    for config in found.values():
        assert config.zip is None  # a regular file: nothing but the common settings
    assert found["fixed_width"].fixed_columns and found["excel"].header_rows == 1
    assert found["text"].delimiter is None and found["delimited"].delimiter == "|"


def test_every_field_line_says_what_it_takes_and_whether_it_is_mandatory():
    import re

    key = re.compile(r"^\s*(?:[A-Za-z_]\w*):")
    bare: list[str] = []
    for path in SPECS.glob("latest_*.yaml"):
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
            if key.match(line) and "#" not in line:
                bare.append(f"{path.name}:{number}: {line.strip()}")
    assert not bare, "fields with no options next to them:\n" + "\n".join(bare[:20])
