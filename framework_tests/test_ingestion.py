"""Source-system structure and the files generated from it. No Spark."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

from lakeflow_framework.cli import main
from lakeflow_framework.config import ConfigValidationError
from lakeflow_framework.ingestion import (
    BUILD_DIR,
    MAP_NAME,
    generate,
    load_sources,
    new_source,
    new_table,
    registry_rows,
)
from lakeflow_framework.metadata import current_objects_sql, object_rows, workflow_rows
from lakeflow_framework.pipeline import build_pipeline

SAMPLE = Path(__file__).resolve().parents[1] / "framework_examples" / "ingestion"

LEGACY_SOURCE = """\
source_system: legacy
domain: finance
owner: legacy.owner@jll.com
kind: cloud_files
deliveries:
  daily:
    trigger: file_arrival
    path: abfss://landing@storage.dfs.core.windows.net/legacy/
"""

LEGACY_SPEC = """\
pipeline_id: legacy_credits
domain: finance
data_domain: credits
team: legacy_squad
technical_owner: legacy.owner@jll.com
layer: bronze
job_name: legacy_daily
delivery: daily
requested_by: legacy
data:
  classification: internal
source_to_raw:
  method: copy_into
  source:
    system: legacy
    format: csv
    path: abfss://landing@storage.dfs.core.windows.net/legacy/credits/
    delimiter: ","
    header: true
  raw:
    schema: legacy_raw
    table: credits
raw_to_bronze:
  bronze:
    schema: legacy_bronze
    table: credits
  columns:
    - name: credit_id
      type: string
quarantine:
  schema: legacy_quarantine
"""


@pytest.fixture()
def bundle(tmp_path: Path) -> Path:
    """The billing source only: one SFTP source with one table."""

    shutil.copytree(SAMPLE / "sources" / "billing", tmp_path / "sources" / "billing")
    return tmp_path


def _add_table(bundle: Path, name: str, requested_by: str, **changes: str) -> Path:
    """A second table in the billing source, as another team would add it."""

    folder = bundle / "sources" / "billing" / requested_by
    folder.mkdir(parents=True, exist_ok=True)
    text = (bundle / "sources" / "billing" / "billing" / "billing_invoices.yaml").read_text(
        encoding="utf-8"
    )
    text = text.replace("billing_invoices", f"billing_{name}")
    text = text.replace("requested_by: billing", f"requested_by: {requested_by}")
    text = text.replace("table: invoices", f"table: {name}")
    text = text.replace("raw_path: invoices/", f"raw_path: {name}/")
    for old, new in changes.items():
        text = text.replace(old, new)
    path = folder / f"billing_{name}.yaml"
    path.write_text(text, encoding="utf-8")
    return path


def test_only_a_job_with_a_table_that_declares_no_columns_gets_the_infer_task(bundle: Path) -> None:
    path = _add_table(bundle, "notes", "collections")
    text = path.read_text(encoding="utf-8")
    # no dedup, keys, columns or rules: a table whose columns can only come from the data
    path.write_text(
        text[: text.index("  dedup: true")] + text[text.index("quarantine:") :], encoding="utf-8"
    )
    generate(bundle)
    job = _job(bundle)
    tasks = {task["task_key"]: task for task in job["tasks"]}
    assert list(tasks) == ["refresh_pipeline", "infer_columns"]
    assert tasks["infer_columns"]["depends_on"] == [{"task_key": "refresh_pipeline"}]
    # only the table with nothing declared is named, not the billing table that declares columns
    assert tasks["infer_columns"]["spark_python_task"]["parameters"][2:] == ["billing_notes"]
    assert [env["environment_key"] for env in job["environments"]] == ["framework_env"]


def test_a_table_that_adds_new_columns_has_its_registry_refreshed_after_every_run(
    bundle: Path,
) -> None:
    path = _add_table(
        bundle,
        "notes",
        "collections",
        **{"raw_path: notes/": "raw_path: notes/\n  schema_evolution: add_new_columns"},
    )
    text = path.read_text(encoding="utf-8")
    path.write_text(
        text[: text.index("  dedup: true")] + text[text.index("quarantine:") :], encoding="utf-8"
    )
    generate(bundle)
    tasks = {task["task_key"]: task for task in _job(bundle)["tasks"]}
    assert list(tasks) == ["refresh_pipeline", "infer_columns_refresh"]
    assert tasks["infer_columns_refresh"]["spark_python_task"]["parameters"][2:] == [
        "--refresh",
        "billing_notes",
    ]


def test_a_job_with_a_fail_rule_gets_a_task_that_parks_blocked_files_even_after_a_failure(
    bundle: Path,
) -> None:
    # a table whose rule fails the load when a row breaks it
    _add_table(
        bundle,
        "audit",
        "collections",
        **{"      expression: amount >= 0": "      expression: amount >= 0\n      on_fail: fail"},
    )
    generate(bundle)
    job = _job(bundle)
    tasks = {task["task_key"]: task for task in job["tasks"]}
    assert list(tasks) == ["refresh_pipeline", "park_failed_files"]
    park = tasks["park_failed_files"]
    # a blocked file fails the update, so the task has to run when the refresh did not succeed
    assert park["run_if"] == "ALL_DONE"
    assert park["depends_on"] == [{"task_key": "refresh_pipeline"}]
    assert park["spark_python_task"]["parameters"][2:] == ["billing_audit"]
    assert [env["environment_key"] for env in job["environments"]] == ["framework_env"]


def test_a_job_with_no_fail_rule_has_no_parking_task(bundle: Path) -> None:
    generate(bundle)
    assert "park_failed_files" not in {task["task_key"] for task in _job(bundle)["tasks"]}


ZIPPED = (
    '  zip:\n    glob: "receipts_*.zip"\n    members: "{members}"\n    control: {{where: none}}\n'
)


def _zip_table(bundle: Path, name: str, members: str = "rcpt_*.csv") -> Path:
    path = _add_table(
        bundle,
        name,
        "collections",
        **{f"raw_path: {name}/": f"raw_path: {name}/\n" + ZIPPED.format(members=members)},
    )
    text = path.read_text(encoding="utf-8")
    path.write_text(
        text[: text.index("  dedup: true")] + text[text.index("  columns:") :], encoding="utf-8"
    )
    return path


def test_a_zipped_table_is_archive_before_the_pipeline_and_reconciled_after(bundle: Path) -> None:
    _zip_table(bundle, "receipts")
    generate(bundle)
    job = _job(bundle)
    tasks = {task["task_key"]: task for task in job["tasks"]}
    assert list(tasks) == ["unpack_zips", "refresh_pipeline", "reconcile_zips"]
    assert tasks["refresh_pipeline"]["depends_on"] == [{"task_key": "unpack_zips"}]
    assert tasks["unpack_zips"]["spark_python_task"]["parameters"] == [
        "--catalog",
        "${var.catalog}",
        "--run-id",
        "{{job.run_id}}",
        "billing_receipts",
    ]
    recon = tasks["reconcile_zips"]
    assert recon["run_if"] == "ALL_DONE"
    assert recon["depends_on"] == [{"task_key": "refresh_pipeline"}, {"task_key": "unpack_zips"}]
    assert recon["spark_python_task"]["python_file"] == "../../src/reconcile_zips.py"
    assert [env["environment_key"] for env in job["environments"]] == ["framework_env"]
    # another table still reads files as they land, so the whole volume is watched
    assert job["trigger"]["file_arrival"]["url"].endswith("/landing/")


def test_a_delivery_of_only_zips_watches_only_the_zip_folder(bundle: Path) -> None:
    _zip_table(bundle, "receipts")
    (bundle / "sources" / "billing" / "billing" / "billing_invoices.yaml").unlink()
    generate(bundle)
    assert _job(bundle)["trigger"]["file_arrival"]["url"].endswith("/landing/inbound/")


def test_two_tables_cannot_take_the_same_file_from_one_zip(bundle: Path) -> None:
    _zip_table(bundle, "receipts")
    _zip_table(bundle, "refunds", members="rcpt_2*.csv")
    with pytest.raises(ValueError, match="can match one file"):
        generate(bundle)


def test_two_tables_can_take_different_files_from_one_zip(bundle: Path) -> None:
    _zip_table(bundle, "receipts")
    _zip_table(bundle, "refunds", members="refund_*.csv")
    generate(bundle)
    (unpack,) = [t for t in _job(bundle)["tasks"] if t["task_key"] == "unpack_zips"]
    assert unpack["spark_python_task"]["parameters"][4:] == ["billing_receipts", "billing_refunds"]


def _job(bundle: Path, name: str = "billing_daily") -> dict:
    document = yaml.safe_load(
        (bundle / BUILD_DIR / "resources" / f"{name}.job.yml").read_text("utf-8")
    )
    return document["resources"]["jobs"][name]


def _tasks(bundle: Path, name: str = "billing_daily") -> dict:
    return {task["task_key"]: task for task in _job(bundle, name)["tasks"]}


def _settings(bundle: Path, name: str = "billing_daily") -> dict:
    text = (bundle / BUILD_DIR / "resources" / f"{name}.pipeline.yml").read_text("utf-8")
    (pipeline,) = yaml.safe_load(text)["resources"]["pipelines"].values()
    return pipeline["configuration"]


def test_every_source_kind_is_in_the_sample() -> None:
    systems = {system.name: system for system in load_sources(SAMPLE)}
    kinds = {name: system.kind for name, system in systems.items()}
    assert kinds["billing"] == "sftp_files"
    assert kinds["erp"] == "database"
    assert kinds["hr_docs"] == "sharepoint_files"
    assert kinds["abs"] == "sftp_files"
    assert kinds["policies"] == "sharepoint_files"
    assert kinds["claims_db"] == "database"
    assert [t.config.load_method for t in systems["billing"].tables] == ["volume_files"]
    assert {t.config.load_method for t in systems["erp"].tables} == {"database_table"}
    assert len(systems["erp"].tables) == 2


def test_sample_loads_with_its_delivery_and_requester(bundle: Path) -> None:
    (system,) = load_sources(bundle)
    assert system.name == "billing" and system.domain == "finance"
    assert system.raw_volume == {"schema": "billing_raw", "volume": "landing"}
    (table,) = system.tables
    assert table.delivery == "daily"
    assert table.requested_by == "billing"


def test_two_teams_can_add_tables_to_one_source_system(bundle: Path) -> None:
    _add_table(bundle, "credits", "collections")
    (system,) = load_sources(bundle)
    assert sorted(table.requested_by for table in system.tables) == ["billing", "collections"]
    generate(bundle)
    assert "| collections | 1 | billing |" in (bundle / MAP_NAME).read_text("utf-8")


def test_generate_writes_then_is_up_to_date(bundle: Path) -> None:
    written = generate(bundle)
    assert written == sorted(
        [
            "SOURCE_MAP.md",
            f"{BUILD_DIR}/manifests/billing_daily.json",
            f"{BUILD_DIR}/pipelines/billing_daily.py",
            f"{BUILD_DIR}/resources/billing_daily.job.yml",
            f"{BUILD_DIR}/resources/billing_daily.pipeline.yml",
        ]
    )
    # --check only drifts the committed map, not gitignored .build/ artifacts.
    assert generate(bundle, check=True) == []
    assert generate(bundle) == []


def test_resource_keys_are_unique_and_the_job_refreshes_its_pipeline(bundle: Path) -> None:
    generate(bundle)
    pipelines = yaml.safe_load(
        (bundle / BUILD_DIR / "resources" / "billing_daily.pipeline.yml").read_text("utf-8")
    )
    (pipeline_key,) = pipelines["resources"]["pipelines"]
    assert pipeline_key != "billing_daily"  # the job's key
    refresh = _tasks(bundle)["refresh_pipeline"]
    assert refresh["pipeline_task"]["pipeline_id"] == f"${{resources.pipelines.{pipeline_key}.id}}"
    assert pipelines["resources"]["pipelines"][pipeline_key]["event_log"] == {
        "catalog": "${var.catalog}",
        "schema": "framework_events",
        "name": "billing_daily_event_log",
    }
    tags = _job(bundle)["tags"]
    assert tags["lakeflow_framework_workflow"] == "billing_daily"
    assert {key: tags[key] for key in ("owner", "domain", "delivery", "data_domain")} == {
        "owner": "billing",
        "domain": "finance",
        "delivery": "daily",
        "data_domain": "invoices",
    }
    assert set(tags) >= {"owner_email", "source_kind", "requested_by"}


def test_check_fails_when_a_table_is_added_without_regenerating(bundle: Path) -> None:
    generate(bundle)
    _add_table(bundle, "credits", "collections")
    assert generate(bundle, check=True)
    assert main(["generate", str(bundle), "--check"]) == 1
    assert main(["generate", str(bundle)]) == 0
    assert main(["generate", str(bundle), "--check"]) == 0


def test_one_delivery_is_one_pipeline_and_one_job_for_every_team(bundle: Path) -> None:
    _add_table(bundle, "credits", "collections")
    generate(bundle)
    source = (bundle / BUILD_DIR / "pipelines" / "billing_daily.py").read_text("utf-8")
    assert 'build_pipelines(["billing_credits", "billing_invoices"])' in source
    # Only the refresh: the pipeline records its own counts, status, and errors (an event hook),
    # and framework_runs records the job runs. Both tables declare columns, so nothing is inferred.
    assert [task["task_key"] for task in _job(bundle)["tasks"]] == ["refresh_pipeline"]
    job = _job(bundle)
    assert "run_as" not in job
    assert job["performance_target"] == "PERFORMANCE_OPTIMIZED"
    assert "environments" not in job  # nothing in the job runs Python
    settings = _settings(bundle)
    assert "lff.manifest" in settings
    assert settings["lff.manifest"].endswith(f"{BUILD_DIR}/manifests/billing_daily.json")
    manifest = json.loads(
        (bundle / BUILD_DIR / "manifests" / "billing_daily.json").read_text("utf-8")
    )
    assert {item["pipeline_id"] for item in manifest["pipelines"]} == {
        "billing_credits",
        "billing_invoices",
    }
    assert manifest["content_hash"]


def test_source_run_as_is_written_on_the_job_and_pipeline(bundle: Path) -> None:
    source = bundle / "sources" / "billing" / "source.yaml"
    text = source.read_text(encoding="utf-8")
    source.write_text(
        text.replace(
            "kind: sftp_files\n",
            "kind: sftp_files\nrun_as: 11111111-2222-3333-4444-555555555555\n",
        ),
        encoding="utf-8",
    )
    generate(bundle)
    job = _job(bundle)
    assert job["run_as"] == {"service_principal_name": "11111111-2222-3333-4444-555555555555"}
    pipeline = yaml.safe_load(
        (bundle / BUILD_DIR / "resources" / "billing_daily.pipeline.yml").read_text("utf-8")
    )["resources"]["pipelines"]["billing_daily_pipeline"]
    assert pipeline["run_as"] == job["run_as"]


def test_file_sources_fire_when_files_land_in_the_raw_volume(bundle: Path) -> None:
    generate(bundle)
    url = _job(bundle)["trigger"]["file_arrival"]["url"]
    assert url == "/Volumes/${var.catalog}/billing_raw/landing/"
    assert "batch_load" not in _tasks(bundle)


def test_database_job_has_a_schedule_and_syncs_both_tables(tmp_path: Path) -> None:
    shutil.copytree(SAMPLE / "sources" / "erp", tmp_path / "sources" / "erp")
    generate(tmp_path)
    job = _job(tmp_path, "erp_nightly")
    assert job["schedule"]["quartz_cron_expression"] == "0 0 2 * * ?"
    assert "trigger" not in job
    manifest = json.loads(
        (tmp_path / BUILD_DIR / "manifests" / "erp_nightly.json").read_text("utf-8")
    )
    assert len(manifest["pipelines"]) == 2
    assert _settings(tmp_path, "erp_nightly")["lff.manifest"].endswith(
        f"{BUILD_DIR}/manifests/erp_nightly.json"
    )
    source = (tmp_path / BUILD_DIR / "pipelines" / "erp_nightly.py").read_text("utf-8")
    assert 'build_pipelines(["erp_customers", "erp_orders"])' in source


def test_scheduled_delivery_gets_a_schedule_not_a_file_trigger(bundle: Path) -> None:
    folder = bundle / "sources" / "billing"
    text = (folder / "source.yaml").read_text("utf-8")
    text = text.replace("trigger: file_arrival", 'schedule: "0 0 2 * * ?"')
    (folder / "source.yaml").write_text(text, "utf-8")
    generate(bundle)
    job = _job(bundle)
    assert job["schedule"]["quartz_cron_expression"] == "0 0 2 * * ?"
    assert "trigger" not in job


def test_cloud_files_methods_are_not_in_the_mvp(bundle: Path) -> None:
    folder = bundle / "sources" / "legacy" / "legacy"
    folder.mkdir(parents=True)
    (folder.parent / "source.yaml").write_text(LEGACY_SOURCE, "utf-8")
    (folder / "legacy_credits.yaml").write_text(LEGACY_SPEC, "utf-8")
    with pytest.raises(ConfigValidationError) as caught:
        generate(bundle)
    assert any("is not in the MVP" in error for error in caught.value.errors)


def test_cloud_files_source_keeps_its_raw_table_and_adds_a_batch_load_step(bundle: Path) -> None:
    folder = bundle / "sources" / "legacy" / "legacy"
    folder.mkdir(parents=True)
    (folder.parent / "source.yaml").write_text(LEGACY_SOURCE, "utf-8")
    (folder / "legacy_credits.yaml").write_text(LEGACY_SPEC, "utf-8")
    generate(bundle, allow_frozen=True)
    tasks = _tasks(bundle, "legacy_daily")
    assert list(tasks["batch_load"]["spark_python_task"]["parameters"]) == [
        "--catalog",
        "${var.catalog}",
        "${workspace.file_path}/sources/legacy/legacy/legacy_credits.yaml",
    ]
    assert tasks["refresh_pipeline"]["depends_on"] == [{"task_key": "batch_load"}]
    assert _job(bundle, "legacy_daily")["trigger"]["file_arrival"]["url"].startswith("abfss://")


def test_cloud_files_file_arrival_can_watch_a_volume(bundle: Path) -> None:
    folder = bundle / "sources" / "legacy" / "legacy"
    folder.mkdir(parents=True)
    volume = "/Volumes/framework_dev/legacy_raw/landing/"
    (folder.parent / "source.yaml").write_text(
        LEGACY_SOURCE.replace(
            "abfss://landing@storage.dfs.core.windows.net/legacy/",
            volume,
        ),
        "utf-8",
    )
    (folder / "legacy_credits.yaml").write_text(
        LEGACY_SPEC.replace(
            "abfss://landing@storage.dfs.core.windows.net/legacy/credits/",
            volume + "credits/",
        ),
        "utf-8",
    )
    generate(bundle, allow_frozen=True)
    assert _job(bundle, "legacy_daily")["trigger"]["file_arrival"]["url"] == volume


def test_specs_do_not_name_a_catalog_and_jobs_pass_the_environment_catalog(bundle: Path) -> None:
    spec = bundle / "sources/billing/billing/billing_invoices.yaml"
    assert "catalog:" not in spec.read_text("utf-8")
    generate(bundle)
    assert _settings(bundle)["lff.catalog"] == "${var.catalog}"
    (system,) = load_sources(bundle)
    assert all(table.config.catalog == "catalog" for table in system.tables)


def test_removed_table_removes_its_generated_files_and_leaves_others(bundle: Path) -> None:
    generate(bundle)
    # Hand-written resources stay under resources/; generated output is under .build/.
    (bundle / "resources").mkdir(exist_ok=True)
    (bundle / "resources" / "hand_written.job.yml").write_text("resources: {}\n", "utf-8")
    folder = bundle / "sources" / "billing"
    text = (folder / "source.yaml").read_text("utf-8").replace("daily:", "nightly:")
    (folder / "source.yaml").write_text(text, "utf-8")
    spec_path = folder / "billing" / "billing_invoices.yaml"
    spec = spec_path.read_text("utf-8")
    spec_path.write_text(
        spec.replace("delivery: daily", "delivery: nightly").replace(
            "billing_daily", "billing_nightly"
        ),
        "utf-8",
    )
    generate(bundle)
    assert not (bundle / BUILD_DIR / "resources" / "billing_daily.job.yml").exists()
    assert (bundle / BUILD_DIR / "resources" / "billing_nightly.job.yml").exists()
    assert (bundle / "resources" / "hand_written.job.yml").exists()


@pytest.mark.parametrize("kind", ["sftp_files", "sharepoint_files", "database", "cloud_files"])
def test_scaffolds_work_for_every_kind_and_are_refused_until_finished(
    tmp_path: Path, kind: str
) -> None:
    source = new_source(
        tmp_path, "retail", "orders", owner="orders.owner@jll.com", kind=kind, delivery="hourly"
    )
    assert source == tmp_path / "sources/orders/source.yaml"
    table = new_table(tmp_path, "retail", "orders", "events", requested_by="sales", delivery=None)
    assert table == tmp_path / "sources/orders/sales/orders_events.yaml"
    text = table.read_text("utf-8")
    if kind == "cloud_files":
        # A cloud_files spec carries its own source_to_raw, so it is not filled in from source.yaml.
        assert "delivery: hourly" in text and "requested_by: sales" in text
    else:
        # The folder, source.yaml and its only delivery already say these.
        assert "delivery:" not in text and "requested_by:" not in text
    with pytest.raises(ConfigValidationError) as caught:
        generate(tmp_path)
    assert any("replace every TODO" in error for error in caught.value.errors)


def test_a_finished_scaffold_generates(tmp_path: Path) -> None:
    new_source(
        tmp_path, "retail", "orders", owner="orders.owner@jll.com", kind="sftp_files",
        delivery="hourly",
    )  # fmt: skip
    new_table(tmp_path, "retail", "orders", "events", requested_by="sales", delivery=None)
    folder = tmp_path / "sources/orders"
    for path in folder.rglob("*.yaml"):
        text = path.read_text("utf-8").replace("TODO_column_name", "event_id")
        text = text.replace("TODO_volume", "landing")  # the table names its own volume
        text = text.replace("TODO describe the column", "Event identifier")
        path.write_text(text.replace("TODO describe the table", "Order events"), "utf-8")
    assert f"{BUILD_DIR}/resources/orders_hourly.job.yml" in generate(tmp_path)


def test_scaffold_refuses_to_overwrite_and_to_guess_a_delivery(tmp_path: Path) -> None:
    kwargs = {"owner": "orders.owner@jll.com", "kind": "database", "delivery": "daily"}
    new_source(tmp_path, "retail", "orders", **kwargs)
    with pytest.raises(ConfigValidationError):
        new_source(tmp_path, "retail", "orders", **kwargs)
    with pytest.raises(ConfigValidationError):
        new_source(tmp_path, "retail", "orders", **{**kwargs, "kind": "ftp"})
    with pytest.raises(ConfigValidationError):
        new_table(tmp_path, "retail", "missing", "events", requested_by="sales", delivery=None)
    with pytest.raises(ConfigValidationError):
        new_table(tmp_path, "retail", "orders", "bad name", requested_by="sales", delivery=None)
    source = tmp_path / "sources/orders/source.yaml"
    # A second delivery, added right after the first.
    first = '    schedule: "0 0 2 * * ?"\n'
    assert first in source.read_text("utf-8")
    source.write_text(
        source.read_text("utf-8").replace(
            first, first + "  weekly:\n    schedule: '0 0 3 ? * MON'\n"
        ),
        "utf-8",
    )
    with pytest.raises(ConfigValidationError) as caught:
        new_table(tmp_path, "retail", "orders", "events", requested_by="sales", delivery=None)
    assert "pass --delivery" in caught.value.errors[0]


def test_duplicate_pipeline_id_is_rejected(bundle: Path) -> None:
    folder = bundle / "sources" / "billing" / "billing"
    shutil.copy(folder / "billing_invoices.yaml", folder / "billing_invoices_copy.yaml")
    with pytest.raises(ConfigValidationError) as caught:
        load_sources(bundle)
    assert any("already used" in error or "written by" in error for error in caught.value.errors)


def test_extends_profile_and_table_group_expand(tmp_path: Path) -> None:
    """Profile + tables: group — table entry beats profile; one file → many configs."""

    from lakeflow_framework.config import DatabaseSourceOptions

    shutil.copytree(SAMPLE / "sources" / "claims_db", tmp_path / "sources" / "claims_db")
    # Drop per-table files; replace with one group that extends a profile.
    for path in (tmp_path / "sources" / "claims_db").rglob("claims_db_*.yaml"):
        path.unlink()
    (tmp_path / "profiles").mkdir()
    (tmp_path / "profiles" / "db_merge_confidential.yaml").write_text(
        "data:\n  classification: confidential\nsource:\n  mode: merge\n",
        encoding="utf-8",
    )
    group = tmp_path / "sources" / "claims_db" / "actuarial" / "claims_tables.yaml"
    group.write_text(
        """\
spec_version: 1
extends: profiles/db_merge_confidential
data_domain: claims
notify:
  on_failure:
    - claims.owner@jll.com
tables:
  - name: claims
    source:
      table: dbo.claims
    primary_keys: [claim_id]
    pii: [pii_basic]
    raw_to_bronze:
      columns:
        - name: claim_id
          type: string
          description: Claim identifier
  - name: parties
    source:
      table: dbo.parties
    mode: snapshot
    primary_keys: [party_id]
    raw_to_bronze:
      columns:
        - name: party_id
          type: string
          description: Party identifier
""",
        encoding="utf-8",
    )
    (system,) = load_sources(tmp_path)
    assert sorted(t.config.pipeline_id for t in system.tables) == [
        "claims_db_claims",
        "claims_db_parties",
    ]
    claims = next(t.config for t in system.tables if t.config.pipeline_id == "claims_db_claims")
    parties = next(t.config for t in system.tables if t.config.pipeline_id == "claims_db_parties")
    assert claims.tags["bronze"].classification == "confidential"
    assert claims.tags["bronze"].pii == ["pii_basic"]
    assert isinstance(claims.source_options, DatabaseSourceOptions)
    assert claims.source_mode == "merge"  # from profile
    assert parties.source_mode == "snapshot"  # table entry beats profile
    assert claims.bronze_table == "claims"
    assert parties.bronze_table == "parties"
    generate(tmp_path)
    assert (tmp_path / BUILD_DIR / "manifests" / "claims_db_nightly.json").is_file()


def test_same_target_table_in_two_pipelines_is_rejected(bundle: Path) -> None:
    _add_table(bundle, "again", "collections", **{"table: again": "table: invoices"})
    with pytest.raises(ConfigValidationError) as caught:
        load_sources(bundle)
    assert any("is written by" in error for error in caught.value.errors)


def test_source_folder_without_source_yaml_is_rejected(bundle: Path) -> None:
    (bundle / "sources" / "billing" / "source.yaml").unlink()
    with pytest.raises(ConfigValidationError) as caught:
        load_sources(bundle)
    assert any("source.yaml is missing" in error for error in caught.value.errors)


def test_table_must_name_a_known_delivery(bundle: Path) -> None:
    _add_table(bundle, "credits", "collections", **{"delivery: daily": "delivery: weekly"})
    with pytest.raises(ConfigValidationError) as caught:
        load_sources(bundle)
    assert "delivery must be one of daily" in " ".join(caught.value.errors)


def test_requester_is_the_folder_when_the_spec_leaves_it_out(bundle: Path) -> None:
    path = _add_table(bundle, "credits", "collections")
    text = path.read_text(encoding="utf-8").replace("requested_by: collections\n", "")
    path.write_text(text, encoding="utf-8")
    (system,) = load_sources(bundle)
    assert sorted(table.requested_by for table in system.tables) == ["billing", "collections"]


def test_a_requester_that_is_not_the_folder_is_rejected(bundle: Path) -> None:
    path = _add_table(bundle, "credits", "collections")
    text = path.read_text(encoding="utf-8").replace(
        "requested_by: collections", "requested_by: someone_else"
    )
    path.write_text(text, encoding="utf-8")
    with pytest.raises(ConfigValidationError) as caught:
        load_sources(bundle)
    assert "requested_by must be collections" in " ".join(caught.value.errors)


def test_specs_under_sources_use_requested_by_not_project(bundle: Path) -> None:
    path = _add_table(bundle, "credits", "collections")
    text = path.read_text(encoding="utf-8").replace(
        "requested_by: collections", "project: collections"
    )
    path.write_text(text, encoding="utf-8")
    with pytest.raises(ConfigValidationError) as caught:
        load_sources(bundle)
    assert "project is replaced by requested_by" in " ".join(caught.value.errors)


def test_job_name_must_match_the_generated_job(bundle: Path) -> None:
    _add_table(bundle, "credits", "collections", **{"job_name: billing_daily": "job_name: other"})
    with pytest.raises(ConfigValidationError) as caught:
        load_sources(bundle)
    assert any("job_name must be billing_daily" in error for error in caught.value.errors)


def _source_problems(bundle: Path, find: str, replace: str) -> str:
    path = bundle / "sources" / "billing" / "source.yaml"
    path.write_text(path.read_text("utf-8").replace(find, replace), "utf-8")
    with pytest.raises(ConfigValidationError) as caught:
        load_sources(bundle)
    return " ".join(caught.value.errors)


def test_source_kind_rules_are_enforced(bundle: Path) -> None:
    assert "kind must be one of" in _source_problems(bundle, "kind: sftp_files", "kind: ftp")


def test_file_source_needs_a_raw_volume_schema(bundle: Path) -> None:
    errors = _source_problems(bundle, "  schema: billing_raw\n", "")
    assert "needs raw_volume with a schema" in errors


def test_a_table_needs_a_volume_when_source_yaml_names_none(bundle: Path) -> None:
    errors = _source_problems(bundle, "  volume: landing\n", "")
    assert "source.volume is required" in errors


def test_fetch_is_refused_until_it_is_built(bundle: Path) -> None:
    errors = _source_problems(bundle, "deliveries:", "fetch: {from: sftp}\ndeliveries:")
    assert "fetch is not built" in errors


def test_database_source_needs_a_foreign_catalog_and_a_schedule() -> None:
    folder = SAMPLE / "sources" / "erp"
    document = yaml.safe_load((folder / "source.yaml").read_text("utf-8"))
    assert document["foreign_catalog"] and "schedule" in document["deliveries"]["nightly"]


def test_database_delivery_cannot_wait_for_a_file(tmp_path: Path) -> None:
    folder = tmp_path / "sources" / "erp"
    shutil.copytree(SAMPLE / "sources" / "erp", folder)
    path = folder / "source.yaml"
    text = path.read_text("utf-8").replace('schedule: "0 0 2 * * ?"', "trigger: file_arrival")
    path.write_text(text, "utf-8")
    with pytest.raises(ConfigValidationError) as caught:
        load_sources(tmp_path)
    assert "runs on a schedule" in " ".join(caught.value.errors)


def test_spec_shape_must_match_the_source_kind(bundle: Path) -> None:
    folder = bundle / "sources" / "legacy"
    folder.mkdir()
    (folder / "source.yaml").write_text(
        LEGACY_SOURCE.replace("cloud_files", "sftp_files").replace(
            "    path: abfss://landing@storage.dfs.core.windows.net/legacy/\n", ""
        )
        + "raw_volume: {schema: legacy_raw, volume: landing}\n",
        "utf-8",
    )
    project = folder / "legacy"
    project.mkdir()
    (project / "legacy_credits.yaml").write_text(LEGACY_SPEC, "utf-8")
    with pytest.raises(ConfigValidationError) as caught:
        load_sources(bundle, allow_frozen=True)
    assert any("a sftp_files source loads with volume_files" in e for e in caught.value.errors)


def test_table_in_the_wrong_source_folder_is_rejected(bundle: Path) -> None:
    folder = bundle / "sources" / "billing"
    other = bundle / "sources" / "ledger"
    other.mkdir()
    text = (folder / "source.yaml").read_text(encoding="utf-8").replace("billing", "ledger")
    (other / "source.yaml").write_text(text, encoding="utf-8")
    project = other / "billing"
    project.mkdir()
    shutil.copy(folder / "billing" / "billing_invoices.yaml", project / "ledger_invoices.yaml")
    with pytest.raises(ConfigValidationError) as caught:
        load_sources(bundle)
    assert any("pipeline_id must start with ledger_" in error for error in caught.value.errors)


class _Frame:
    def __init__(self, reader: _Reader) -> None:
        self.reader = reader

    def filter(self, where: str) -> _Frame:
        self.reader.wheres.append(where)
        return self

    def selectExpr(self, *parts: str) -> _Frame:
        self.reader.selects.append(parts)
        return self

    def select(self, *parts: str) -> _Frame:
        return self

    def join(self, other, on=None, how=None) -> _Frame:
        return self


class _Reader:
    def __init__(self) -> None:
        self.options: dict[str, str] = {}
        self.loads = 0
        self.wheres: list[str] = []
        self.selects: list[tuple[str, ...]] = []

    def format(self, name: str) -> _Reader:
        self.format_name = name
        return self

    def option(self, key: str, value: str) -> _Reader:
        self.options[key] = value
        return self

    def load(self, path: str) -> _Frame:
        self.loads += 1
        self.path = path
        return _Frame(self)

    def table(self, name: str) -> _Frame:
        return _Frame(self)


class _Spark:
    def __init__(self) -> None:
        self.readStream = _Reader()
        self.read = _Reader()

    def sql(self, statement: str) -> _Frame:
        return _Frame(self.read)


class _Pipelines:
    def __init__(self) -> None:
        self.names: list[str] = []

    def _decorate(self, name: str):
        self.names.append(name)

        def decorate(func):
            func()
            return func

        return decorate

    def table(self, **kwargs):
        return self._decorate(kwargs["name"])

    def temporary_view(self, **kwargs):
        return self._decorate(kwargs["name"])

    def materialized_view(self, **kwargs):
        return self._decorate(kwargs["name"])

    def expect_all(self, _constraints):
        return lambda func: func

    def create_streaming_table(self, **kwargs):
        self.names.append(kwargs["name"])

    def create_auto_cdc_flow(self, **kwargs):
        self.cdc = kwargs

    def create_auto_cdc_from_snapshot_flow(self, **kwargs):
        self.snapshot = kwargs


def test_billing_raw_to_bronze_is_pipeline_job_dataflow_and_flows(bundle: Path) -> None:
    generate(bundle)
    assert 'build_pipelines(["billing_invoices"])' in (
        bundle / BUILD_DIR / "pipelines" / "billing_daily.py"
    ).read_text("utf-8")
    refresh = _tasks(bundle)["refresh_pipeline"]["pipeline_task"]["pipeline_id"]
    assert refresh == "${resources.pipelines.billing_daily_pipeline.id}"

    (system,) = load_sources(bundle)
    config = system.tables[0].config
    rows = object_rows(config)
    flows = {row["full_name"]: row for row in rows if row["object_kind"] == "flow"}
    assert set(flows) == {
        "billing_invoices.raw",
        "billing_invoices.bronze",
        "billing_invoices.quarantine",
    }
    assert flows["billing_invoices.raw"]["relation"] == "reads"
    assert json.loads(flows["billing_invoices.raw"]["config_json"])["path"].endswith(
        "/billing_raw/landing/invoices/"
    )
    assert any(
        row["object_kind"] == "dataflow" and row["full_name"] == "billing_invoices" for row in rows
    )
    securables = {
        row["full_name"]
        for row in rows
        if row["object_kind"] in {"table", "streaming_table", "materialized_view"}
    }
    assert not any("billing_raw" in name for name in securables)
    assert any(name.endswith("billing_bronze.invoices") for name in securables)
    assert any(name.endswith("billing_quarantine.invoices_qrntn") for name in securables)
    (job,) = workflow_rows([config])
    assert job["object_kind"] == "workflow" and job["full_name"] == "billing_daily"
    assert json.loads(job["config_json"]) == {
        "pipeline_ids": ["billing_invoices"],
        "requested_by": ["billing"],
    }

    spark, pipelines = _Spark(), _Pipelines()
    build_pipeline("billing_invoices", spark=spark, pipelines=pipelines, config=config)
    assert spark.readStream.loads == 1
    assert spark.readStream.format_name == "cloudFiles"
    assert "billing_invoices_staged" in pipelines.names
    rules = [part for parts in spark.readStream.selects for part in parts if "amount >= 0" in part]
    assert rules == [rules[0]] and rules[0].endswith(" AS _dq_failed_rules")
    assert spark.readStream.wheres == [
        "_dq_result = 'pass'",
        "_dq_result IN ('fail', 'quarantine')",
    ]
    assert ("* EXCEPT (_dq_failed_rules, _dq_result)",) in spark.readStream.selects
    assert (
        "* EXCEPT (_dq_failed_rules, _dq_result)",
        # new_columns only warns under rescue, so it is not named as a reason for quarantine
        "filter(_dq_failed_rules, rule -> rule NOT IN ('new_columns')) AS failed_rules",
    ) in spark.readStream.selects

    _add_table(bundle, "credits", "billing")
    configs = [table.config for table in load_sources(bundle)[0].tables]
    (job,) = workflow_rows(configs)
    assert json.loads(job["config_json"]) == {
        "pipeline_ids": ["billing_credits", "billing_invoices"],
        "requested_by": ["billing"],
    }


def test_a_spec_with_no_project_sits_next_to_source_yaml(bundle: Path) -> None:
    source = bundle / "sources" / "billing"
    text = (source / "billing" / "billing_invoices.yaml").read_text("utf-8")
    text = text.replace("requested_by: billing\n", "")
    text = text.replace("billing_invoices", "billing_reference")
    text = text.replace("table: invoices", "table: reference")
    text = text.replace("raw_path: invoices/", "raw_path: reference/")
    (source / "billing_reference.yaml").write_text(text, "utf-8")
    (system,) = load_sources(bundle)
    plain = next(
        table for table in system.tables if table.config.pipeline_id == "billing_reference"
    )
    assert plain.requested_by == ""
    text = text.replace("data:", "requested_by: billing\ndata:")
    (source / "billing_reference.yaml").write_text(text, "utf-8")
    with pytest.raises(ConfigValidationError) as caught:
        load_sources(bundle)
    assert "belongs in billing/billing/" in " ".join(caught.value.errors)


def test_registry_rows_use_the_deployed_catalog() -> None:
    rows = registry_rows(SAMPLE, "aal_dev_fdh")
    pipelines = {row["full_name"] for row in rows if row["object_kind"] == "pipeline"}
    assert "billing_invoices" in pipelines
    tables = [
        row["full_name"] for row in rows if row["object_kind"] in {"table", "streaming_table"}
    ]
    assert tables
    assert all(name.startswith("aal_dev_fdh.") for name in tables)
    with pytest.raises(ConfigValidationError):
        registry_rows(SAMPLE, "not a catalog")


def test_every_registry_row_name_can_be_looked_up() -> None:
    from lakeflow_framework.metadata import _object_keys

    rows = registry_rows(SAMPLE, "aal_dev_fdh")
    assert any("->" in row["full_name"] for row in rows if row["object_kind"] == "link")
    names, _, _ = _object_keys(rows)
    assert any("billing_invoices->" in name for name in names)
    statement = current_objects_sql("aal_dev_fdh")
    assert "INNER JOIN _framework_lookup_keys" in statement
    assert "full_name IN (" not in statement
    with pytest.raises(ValueError, match="object name"):
        _object_keys([{**rows[0], "full_name": "x' OR '1'='1"}])


def test_registry_rows_carry_each_source_its_schemas_and_its_job_triggers() -> None:
    import json

    rows = registry_rows(SAMPLE, "aal_dev_fdh")
    by_kind: dict[str, list[dict]] = {}
    for row in rows:
        by_kind.setdefault(row["object_kind"], []).append(row)
    (source,) = [row for row in by_kind["source_system"] if row["full_name"] == "billing"]
    record = json.loads(source["config_json"])
    assert record["domain"] == "finance" and record["owner_email"]
    assert record["deliveries"]["daily"]["job_name"] == "billing_daily"
    schemas = {row["full_name"]: row for row in by_kind["schema"] if row["owner"] == "billing"}
    assert "aal_dev_fdh.billing_bronze" in schemas
    bronze = json.loads(schemas["aal_dev_fdh.billing_bronze"]["config_json"])
    assert bronze["tags"]["owner"] == "billing" and "bronze" in bronze["tags"]["layer"]
    assert schemas["aal_dev_fdh.billing_bronze"]["parent_full_name"] == "billing"
    (workflow,) = [row for row in by_kind["workflow"] if row["full_name"] == "billing_daily"]
    assert json.loads(workflow["config_json"])["delivery_detail"]


def test_deploy_updates_the_registry(tmp_path: Path) -> None:
    """Deploy runs the registry job after the upload. The CLI is not contacted."""

    log = tmp_path / "calls"
    binary = tmp_path / "databricks"
    binary.write_text(
        '#!/bin/sh\nprintf \'%s\\n\' "$*" >> "$DEPLOY_LOG"\n',
        encoding="utf-8",
    )
    binary.chmod(0o755)
    env = os.environ.copy()
    env["PATH"] = f"{tmp_path}{os.pathsep}{env.get('PATH', '')}"
    env["DEPLOY_LOG"] = str(log)
    root = Path(__file__).resolve().parents[1]
    subprocess.run(
        ["bash", "./run.sh", "bundle:deploy", "framework_bundle", "dev", "prof"],
        cwd=root,
        env=env,
        check=True,
    )
    calls = log.read_text(encoding="utf-8").splitlines()
    assert calls == [
        "bundle validate -t dev --profile prof",
        "bundle deploy -t dev --profile prof",
        "bundle run framework_ddl -t dev --profile prof",
        "bundle run framework_system_views -t dev --profile prof",
    ]


def test_deploy_warns_when_the_system_views_cannot_be_created(tmp_path: Path) -> None:
    """Without grants on the system tables the registry still deploys."""

    binary = tmp_path / "databricks"
    binary.write_text(
        '#!/bin/sh\ncase "$*" in *framework_system_views*) exit 1;; esac\n', encoding="utf-8"
    )
    binary.chmod(0o755)
    env = os.environ.copy()
    env["PATH"] = f"{tmp_path}{os.pathsep}{env.get('PATH', '')}"
    result = subprocess.run(
        ["bash", "./run.sh", "bundle:deploy", "framework_bundle", "dev"],
        cwd=Path(__file__).resolve().parents[1],
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0
    assert "framework_system_views failed" in result.stderr
