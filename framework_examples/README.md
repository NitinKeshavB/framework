# Examples

[ingestion](ingestion/README.md) is the set of specs to copy. One source system per kind: `abs` (SFTP files in a raw volume, with and without a project), `policies` (SharePoint Excel), and `claims_db` (a database, snapshot and merge). `billing`, `erp`, and `hr_docs` hold the bronze tables the sample projects in [framework_curation](../framework_curation/README.md) read: `./run.sh projects:generate` checks the projects against these specs.

```mermaid
flowchart LR
  copy["Copy an example source"] --> edit["Fill TODOs in source.yaml + specs"]
  edit --> gen["./run.sh generate / cli generate --check"]
  gen --> real["Move pattern into framework_ingestion"]
```

**Start with [latest_examples](latest_examples/README.md).** It is one spec for each way a file can arrive, in the shortest form the spec allows (`glob`, `acknowledge` and `control` under `source`): a regular file, with a `.OK`, with a footer or header recon line, with an acknowledgement that is not `.OK`, a zip, a zip with control files, with a `.ctl.ok` for each, with one `.OK`, and a zip whose files carry a recon line. Each spec's opening comment shows the files that land and what the job does. `framework_tests/test_latest_examples.py` validates and generates every one.

[zip_formats](zip_formats/README.md) holds one spec per file format (csv, delimited, text, fixed width, json, parquet, avro, excel) and recon style for files that arrive inside zips: a control file per data file, one manifest control file, the first or last line of the file, or none. Its `ackdemo` source adds one spec per acknowledgement and plain-file combination: a `<zip name>.OK` beside a zip, a `<file name>.OK` beside a plain file, a custom suffix, a zip with neither, and plain files (`TI_*.csv`, fixed width, parquet) with and without a `.OK` or a trailer. Each spec's opening comment shows the files that land in `inbound/` and how to use it, including `quote`, `escape`, and `escape_any` (left unset, so the reader keeps its default). It is not deployed; `framework_tests/test_zip_examples.py` validates, generates and unpacks every one.

Platform flow and kinds: [Lucidchart](https://lucid.app/lucidchart/4713f75e-9ce7-407b-a31c-5444a17b9ec9/edit) · [root README](../README.md).

`consumer` is the original single-bundle example: YAML under `configs/bronze`, a one-line pipeline file under `pipelines`, and two hand-written jobs (`finance_ingest` and `example_loads`). It uses the `cloud_files` shape, where files land in a raw table first. Those methods are not in the MVP, so its tests and batch runner validate with `allow_frozen=True`.

It is kept as a reference and for its sample tests. Do not copy it for new work. New tables go in [framework_ingestion](../framework_ingestion/README.md), where pipelines and jobs are generated from the specs. Silver, gold, and data products go in [framework_curation](../framework_curation/README.md).

- It registers `billing_invoices`, which the ingestion sample also registers. Do not deploy both to the same catalog.
- Its specs are flat files that name every setting, `requested_by` included, with no `source.yaml` to inherit from.
- Its jobs list each config by hand and are not generated. Each runs a `batch_load` task, then the pipelines one after another.
