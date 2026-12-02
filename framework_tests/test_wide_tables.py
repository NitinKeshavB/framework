"""A wide table must keep statistics on the column it is clustered by.

Delta keeps statistics on the first 32 columns, and liquid clustering refuses a column without any
(DELTA_CLUSTERING_COLUMN_MISSING_STATS). Every table is clustered on _ingest_timestamp, which comes
after the declared columns, so a table of about 20 columns or more failed on its first write. This
was seen on a 87-column zip table (abs_zip_ctl), in its quarantine table.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from lakeflow_framework.pipeline import AUDIT_COLUMN_ROOM, DELTA_STATS_COLUMNS, _table_options
from test_all_formats import _spec
from test_sources import FILE_SOURCE, _config

PROPERTY = "delta.dataSkippingNumIndexedCols"


def _table(tmp_path: Path, columns: int):
    declared = "".join(f"    - {{name: c{i}, type: string}}\n" for i in range(columns))
    spec = _spec("  format: csv\n", declared)
    return _config(tmp_path, FILE_SOURCE, "files_things.yaml", spec)


def test_the_statistics_reach_the_load_time_of_an_87_column_table(tmp_path: Path) -> None:
    config = _table(tmp_path, 87)

    for layer in ("staged", "bronze", "quarantine"):
        options = _table_options(config, layer)
        assert "_ingest_timestamp" in options["cluster_by"]
        # the indexed range covers every declared column and the audit columns after them
        assert int(options["table_properties"][PROPERTY]) == 87 + AUDIT_COLUMN_ROOM


@pytest.mark.parametrize("columns", [1, 5, DELTA_STATS_COLUMNS - AUDIT_COLUMN_ROOM])
def test_a_narrow_table_keeps_delta_s_default(tmp_path: Path, columns: int) -> None:
    config = _table(tmp_path, columns)

    for layer in ("staged", "bronze", "quarantine"):
        assert PROPERTY not in _table_options(config, layer)["table_properties"]


def test_the_first_width_that_needs_it_gets_it(tmp_path: Path) -> None:
    columns = DELTA_STATS_COLUMNS - AUDIT_COLUMN_ROOM + 1
    config = _table(tmp_path, columns)

    properties = _table_options(config, "bronze")["table_properties"]

    assert int(properties[PROPERTY]) == columns + AUDIT_COLUMN_ROOM > DELTA_STATS_COLUMNS
