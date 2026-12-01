# How to write a file-ingestion spec

One file that says what each option does, when to use it, and what is mandatory. Every statement
here comes from `framework_lff_lib/lakeflow_framework/config.py` and `quality.py`. If a spec
breaks one, `./run.sh generate` refuses it with the message quoted in [Errors](#errors-and-the-fix).

Copy the closest example, then change names and columns:

| You have | Copy |
| --- | --- |
| A file of one format, any quarantine style, any schema evolution | `format_matrix/sources/fmtdemo/finance/fmtdemo_<format>_<style>_<evolution>.yaml` |
| The same file inside a zip, with a recon record | `zip_formats/sources/zipdemo/finance/zipdemo_<format>_<recon>.yaml` |
| A real source with several tables | `ingestion/sources/` |

Marked **required** below means the spec is refused without it. Everything else has a default.

## 0. Where a setting lives, and which source kinds exist

Settings come from four places. The nearest one wins: **table spec > profile (`extends`) >
`source.yaml` > framework default.**

| Place | Holds |
| --- | --- |
| `sources/<system>/source.yaml` | what every table of the system shares: kind, volume, deliveries, owner, run identity |
| `profiles/*.yaml` (`extends: profiles/x`) | a reusable block of table settings |
| the table spec | the table: its source, columns, rules, quarantine |
| the framework | defaults: `rescue`, `append`, `quarantine`, names |

### Source kinds (`source.yaml` `kind`)

| Kind | Status | How the data gets to the framework | The table spec's `source:` takes |
| --- | --- | --- | --- |
| `sftp_files` | built | Another process puts files in the raw volume. The framework reads them | file fields (section 2), optionally `zip` |
| `sharepoint_files` | built | Same: files in a raw volume | file fields, optionally `zip` |
| `database` | built | Lakehouse Federation: a **foreign catalog** over PostgreSQL, Azure SQL, SQL Server or DB2. No JDBC is configured here | `table`, `mode` (section 7) |
| `cloud_files` | **frozen**: validation rejects `autoloader`, `copy_into`, `ctas` | ADLS or S3 | do not use |
| Lakeflow Connect (managed SFTP, SharePoint, JDBC and other connectors) | **not built**. `fetch` in `source.yaml` is refused with "fetch is not built" | ROADMAP phase 1, item 1 | will be named by `fetch`; document it here when it lands |

### `source.yaml`

| Field | Mandatory? | Values |
| --- | --- | --- |
| `source_system` | **required** | Must equal the folder name |
| `domain` | **required** | identifier |
| `owner` | **required** | email |
| `kind` | **required** | `sftp_files` `sharepoint_files` `database` (`cloud_files` frozen) |
| `raw_volume` | **required for file kinds**: `schema` required, `volume` optional | A table may name its own `volume`; this is the default |
| `foreign_catalog` | **required for `database`** | identifier of the federated catalog |
| `engine` | optional, `database` only | `postgresql` `azure_sql` `sql_server` `db2` |
| `deliveries` | **required**, at least one | name -> exactly one of `schedule` (cron) or `trigger: file_arrival`. A database delivery is a schedule only. A `file_arrival` delivery watches one volume, so its tables must share it |
| `run_as` | optional | service principal application id or name; grant it only this source's volume, foreign catalog, bronze schema |
| `performance_target` | optional, `PERFORMANCE_OPTIMIZED` | `STANDARD` `PERFORMANCE_OPTIMIZED` |
| `fetch`, `defaults` | **refused** | |

## 1. The spec skeleton

```yaml
spec_version: 1                  # optional, 1
extends: profiles/db_merge       # optional: a profile of shared settings
pipeline_id: abs_tax             # required. Starts with the source system name, unique
data_domain: gl_accounting       # required. Letters, digits, underscore
description: What the table holds   # optional, up to 1024 characters; the table comment
delivery: daily                  # needed when the source has more than one delivery
job_name: abs_daily              # optional; defaults from the delivery
team: finance_squad              # optional; inherited from the folder or source.yaml
requested_by: finance            # optional; who asked for the table
layer: bronze                    # optional; only bronze exists
technical_owner: a.b@jll.com     # optional; falls back to the source owner
notify: {on_failure: [a@jll.com], on_success: []}   # optional; failure goes to the owner
data:
  classification: internal       # internal | confidential | highly_confidential
  pii: [pii_finance]             # pii_health pii_basic pii_finance pii_biometric pii_personal
# tables: [...]                  # instead of one table, a group: a profile plus short entries

source:                          # section 2
raw_to_bronze:                   # section 4
quarantine:                      # optional, section 5
```

`source.yaml` (one per source system) holds what every table shares: the raw volume, the
deliveries and their schedules, the owner. A table spec only repeats a value to override it.

## 2. `source:` for a file on a volume

| Field | Mandatory? | Values | Use it when |
| --- | --- | --- | --- |
| `volume` | optional if `source.yaml` names `raw_volume.volume` | a volume in the source's raw schema | The table reads a different volume from the default |
| `raw_path` | required for a zip table; otherwise optional | folder inside the volume (not a full `/Volumes/...` path) | The files are in a folder, not the volume root. Never `_failed`, `_unpacked`, `_backfilled` |
| `format` | **required** | `csv` `delimited` `text` `fixed_width` `json` `parquet` `avro` `excel` (`yaml` is accepted by the schema but refused from a raw volume) | Always |
| `file_events` | optional, `false` | `true` `false` | Use file events to detect arrivals; Auto Loader reads only |
| `external_location` | optional | text | `cloud_files` only, which is frozen |
| `delimiter` | **required for `csv` and `delimited`** | up to 3 characters, no `'` | The separator. `.dat` with `\|` is `delimited` |
| `quote` | optional | `"` `'` `none` `double` `single` | Whether fields are wrapped, and in which mark. Omit it and each reader keeps its own default. The control file and an inline recon line use the same quote. `json` accepts `"` or `'` (`'` allows single-quoted strings) and refuses `none` |
| `escape` | optional | one character, or `none` | The character that escapes a quote inside a quoted field. `none` writes the quote twice (`""` or `''`) and a backslash is ordinary text. Omit it when `quote` is set and the escape is `\` |
| `escape_any` | optional, `false` | `true` `false` | That character escapes the next character, whatever it is, not only a quote. On `json` a backslash may precede any character. Leave `escape` unset to use `\` |
| `header` | optional, `true` | `true` `false` | The file has no header row |
| `fixed_columns` | **required for `fixed_width`** | list of `{name, start, length}`, start from 1 | Fixed-width lines (no separator) |
| `header_rows` | **required for `excel`** | `0` `1` | |
| `data_address` | **required for `excel`** | `"'Sheet1'!A1"` | |
| `multiline` | optional, `false` | `true` `false` | A json record spans lines |
| `path_glob` | optional | file-name pattern, see [Patterns](#4-patterns-what-is-accepted) | Only some files in the folder belong to this table. **Not allowed with `zip`** |
| `schema_evolution` | optional, `rescue` | `rescue` `add_new_columns` `fail` `none` | See below |
| `infer_schema` | optional | `typed` `strings` | Only `csv`, `delimited`, `json`. Not allowed for the other formats |
| `max_files_per_trigger` | optional | integer > 0 | Limit how many files one update reads |
| `expect_file` | optional | `true` `false` | A scheduled load expects a file with rows each run (on by default); set `false` for tables that may be empty |
| `zip` | optional | block, section 6 | The files arrive inside zip archives |

What each format needs, minimum:

```yaml
# csv / delimited
format: csv
delimiter: ","            # "|" for delimited
# quote: "'"              # " | ' | none | double | single. Omit: the reader keeps its default
# escape: \               # one character, or none ("" or '' writes the quote twice)
# escape_any: true        # the escape character escapes whatever follows it, on every text format
# text   one column, `value`
format: text
# fixed_width
format: fixed_width
fixed_columns: [{name: record_id, start: 1, length: 6}, {name: amount, start: 7, length: 10}]
# json
format: json              # multiline: true if a record spans lines
# parquet / avro   carry their own types
format: parquet
# excel
format: excel
header_rows: 1
data_address: "'Sheet1'!A1"
```

`quote`, `escape`, and `escape_any` apply to a plain file, a zip member, and an inbound file the same way. They change the load of `csv` and `delimited`, and how a control file or an inline recon line is split. `text` and `fixed_width` still land each line as written. `json` uses `'` for single-quoted strings and `escape_any` for a backslash before any character. `parquet`, `avro`, and `excel` refuse them: the value is already stored.

### `schema_evolution`: a column in the file the table does not have

| Value | The file | Use it when |
| --- | --- | --- |
| `rescue` (default) | Loads. The new values sit in `_rescued_data`. File shows `WARNING` | You want nothing lost and will decide later |
| `add_new_columns` | Loads. The table gains the column (as text until you declare it). `WARNING` | The sender adds columns and you want them. Keep `infer_schema: strings`, or declare the columns |
| `fail` | Blocked. `FAILED`, `schema drift: ...`, moved to `_failed` | A new column must be reviewed first. Fix, then backfill `mode=failed` |
| `none` | Loads. The extra column is ignored | You only ever want the declared columns |

Not every format takes every value:

- `fixed_width` refuses `add_new_columns` (a new column needs a start and a length). Text past the
  last column is `rescue`d, blocks with `fail`, and is ignored with `none`.
- `text` has one `value` column, so `add_new_columns` has nothing to add.
- A value that does not fit a column the table has is never governed by `schema_evolution`. It is
  `on_fail` (section 5).

## 3. `raw_to_bronze:`

| Field | Mandatory? | Notes |
| --- | --- | --- |
| `bronze: {schema, table}` | optional | Defaults: `<source>_bronze` and the pipeline id |
| `columns` | optional | List of `{name, type, description}`. Declaring them fixes the types; a value that does not fit goes to `_rescued_data`. Omit and the columns are inferred after the first load |
| `load_type` | optional, `append` | `append` `scd1` `scd2` `full_refresh`. **A zip table must be `append`** |
| `rules` | optional | Section 5 |
| `on_fail` | optional, `quarantine` | `quarantine` `drop` `warn` `fail`. **Refused without `rules`**, and refused if also set on a rule |
| `primary_keys` | **required for `scd1`/`scd2`** | Also gets an automatic `not_null_<key>` check |
| `watermark_column` | **required for `scd1`/`scd2`** | Orders changes; must be a declared column |
| `delete_when` | optional, `scd1` only | SQL condition; a matching row is kept and flagged `_is_deleted = true` |
| `bronze.cluster_by` | optional | Up to 4 columns, none of type boolean, array, map, struct, binary. See below |
| `description` (top of the spec) | optional | Becomes the table comment, up to 1024 characters |

### How a bronze table is defined

| Aspect | What the spec controls | What the framework fixes |
| --- | --- | --- |
| Columns | `name` (identifier), `type` (default `string`; a plain type with optional `(p,s)`, such as `decimal(18,2)`), `description`, `classification`, `pii` | No `array<...>`, `struct<...>`, `map<...>`: the type pattern refuses `<` `>` |
| Nullability | Nothing on the column. There is **no `nullable` or `NOT NULL`**. Write a rule: `{name: id_present, expression: "id IS NOT NULL"}` and choose its `on_fail` | Keys of `scd1`/`scd2` and the watermark get `not_null_<col>`. Every declared column gets `cast_<col>` |
| Clustering | `bronze.cluster_by`, up to 4 | `_ingest_timestamp` is always put first, then your keys, cut to 4 in total: **your fourth key is dropped**. Without `cluster_by`, an `scd` table clusters on its first 3 `primary_keys` |
| Partitioning | **Not available.** There is no `partition_by`; every table uses liquid clustering | |
| Table properties | Not settable | `quality`, `lakeflow_framework.pipeline_id`, change data feed on, log and deleted-file retention |
| Audit columns | Not settable | `_src_file_path`, `_src_file_name`, `_ingest_timestamp`, `_src_row_hash`, `_rescued_data`, `_batch_id` (and `_is_deleted` with `delete_when`) |
| Row handling | `load_type`, `primary_keys`, `watermark_column`, `delete_when` | |
| Names and place | `bronze.schema`, `bronze.table`, `quarantine.schema`, `quarantine.table` | Defaults: `<source>_bronze`, the pipeline id, `_qrntn` suffix |

## 4. Patterns: what is accepted

There are two kinds of pattern, and they are not the same language.

### File-name patterns (globs, not regex)

Used by `source.path_glob`, `zip.glob`, `zip.members`, `inbound.glob`, `zip.control.file`, and a
control file's `file_column` values.

| You write | Means | Accepted? |
| --- | --- | --- |
| `*` | any run of characters | yes |
| `?` | exactly one character | yes |
| `{token}` | a part both a data file and its control file share. **At most once** | in `zip.members` and `zip.control.file` only, and both or neither |
| `cm_*.csv`, `ABS_*_01730.dat`, `csv_{token}.csv` | | yes |
| `[a-z]`, `(a\|b)`, `\d`, `.*` | regex syntax | **no**: `[ ] { }` and `/ \` are refused |
| `folder/file.csv` | a path | **no**: a name only |

`zip.glob` also must end `.zip` and must not have `{token}`. Matching is case-sensitive for zip
names and members.

### Rule patterns (real regex, Java flavour)

Inside a rule `expression`, `rlike` (same as `regexp`) takes a Java regular expression. The rule
text is checked first, so a pattern that breaks the rule grammar is refused too.

| Accepted | Example |
| --- | --- |
| Anchors, classes, groups, alternation, quantifiers | `^[0-9]{4}$`, `^(NEW\|OPEN)$`, `^INV-[0-9]{6}$` |
| Case-insensitive prefix | `(?i)^(new\|open)$` |
| `regexp_extract(col, 'pat', n)`, `regexp_replace(col, 'pat', 'x')` | `length(regexp_extract(code, '^([A-Z]{3})-[0-9]+$', 1)) = 3` |
| `col rlike 'pat'`, `NOT col rlike 'pat'` | |

Refused or silently wrong:

- **Backslash escapes.** `'\d+'` is read as `d+` and is simply false. Write `[0-9]`, `[.]`, `[ ]`,
  `[A-Za-z0-9_]`, `[+]`.
- `;`, `--`, `/*` anywhere, even inside a pattern.
- A denied word anywhere, even inside a pattern: `select from where join union with insert update
  delete drop table values set add remove list window over exists` and similar. `^(add|remove)$`
  is refused: use `IN ('add', 'remove')`.
- A column the table does not have, or a function that is not approved.
- Not anchored: `rlike` matches anywhere, so `[0-9]{3}` accepts `abc123xyz`. Use `^...$`.
- NULL fails a rule. For an optional column write `col IS NULL OR col rlike '...'`.

Common patterns: digits `^[0-9]+$`, number `^-?[0-9]+([.][0-9]+)?$`, date text
`^[0-9]{4}-[0-9]{2}-[0-9]{2}$`, 4-digit postcode `^[0-9]{4}$`, email
`^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+[.][A-Za-z]{2,}$`. The full list is in
`framework_ingestion/QUALITY_RULES.md`.

## 5. Rules and quarantine

A spec with **no `rules` and no `quarantine:` block has no quarantine table**: nothing is lost and
the framework's own checks only warn. Add either one and the table exists (`<bronze>_qrntn`).

```yaml
raw_to_bronze:
  rules:
    - {name: record_id_present, expression: "record_id IS NOT NULL AND length(trim(record_id)) > 0"}
    - {name: amount_not_negative, expression: "amount >= 0", on_fail: fail}   # a per-rule action
  on_fail: drop            # OR per rule, never both
quarantine: {schema: fmtdemo_quarantine, table: my_rejects}   # optional: only to rename
```

Each rule: `name` (**required**, letters digits underscore, unique) and `expression` (**required**,
true for a good row). `on_fail` and `enabled: false` are optional.

| `on_fail` | A failing row | The file | Use it when |
| --- | --- | --- | --- |
| `quarantine` (default) | to quarantine; good rows load | loads | Keep good data now, look at the bad later |
| `drop` | kept nowhere, counted in `rows_dropped` | loads | The bad rows are noise |
| `warn` | loads | `WARNING` | A rule you are still tuning |
| `fail` | to quarantine | **the whole file is blocked** and moved to `_failed` | One bad row makes the file untrustworthy |

Every format takes every action. The one thing `on_fail` never governs is a new column
(`schema_evolution` does).

## 6. `source.zip`: files that arrive in zip archives

Add it under `source:`. The framework extracts each zip into `<raw_path>/<grain>/<zip>__<member>`
before the pipeline runs, then checks the recon afterwards. The table must be `append`, must have
a `raw_path`, and `raw_path` must not be (or be inside) the zip `folder`.

| Field | Mandatory? | Values / default | Use it when |
| --- | --- | --- | --- |
| `glob` | **required** | archive pattern ending `.zip` | Always |
| `members` | **required** | data file pattern; `{token}` once | Always. Two tables may share a zip but must not match the same member |
| `folder` | optional, `inbound` | a volume folder, not starting `_` | Zips land elsewhere |
| `on_fail` | optional, `continue` | `continue` `block_zip` | `continue`: other members load. `block_zip`: one bad member takes the whole zip out |
| `grain` | optional; default is set from the delivery's schedule | `day` `minute` `month` | The date folder: `yyyymmdd`, `yyyymmddhhmi`, `yyyymm`. Set it only to override the schedule |
| `control` | optional, `{where: none}` | block below | The sender gives a recon figure. Left out, every member just loads |
| `acknowledge` | optional, none | block in [Acknowledgement files](#acknowledgement-files-ok) | The sender sends a companion `.OK` when the delivery is complete |

Nothing beyond `glob` and `members` is needed: a zip with no `control` and no `acknowledge` is
unzipped and loaded like any other file, with no recon and no waiting.

### Where to put the zips: the volume layout

```
/Volumes/<catalog>/<raw_schema>/<volume>/          the volume (source.yaml raw_volume)
  inbound/                  YOU CREATE. Upload zips here (zip.folder, default "inbound")
  <raw_path>/<grain>/       the job creates. Members: <zip name>__<member name>
  _unpacked/<grain>/        the job creates. The zip after a good extract, plus <zip>.json (its recon)
  _failed/<grain>/          the job creates. A zip that failed, or a file a fail rule or drift blocked
  _backfilled/              the job creates. Files a backfill loaded before the pipeline did
```

- **Create once, before the first run:** the schema, the volume, and the `inbound/` folder. If
  `inbound/` does not exist the unpack step finds no zip and does nothing, without an error. Every
  other folder is created by the job. `<raw_path>` is the table's `raw_path`.
- **`<grain>`** is the run's date in UTC: `yyyymmdd` (once a day), `yyyymmddhhmi` (more than once a
  day or `file_arrival`), `yyyymm` (once a month). Set it with `zip.grain` or let the delivery's schedule choose.
- **`inbound/` is flat: no date folders.** Only files directly in it are read; a subfolder is
  ignored, so a zip in `inbound/20261101/` is never extracted. Put the date in the zip's name
  (`CM_20261101.zip`, matched by `zip.glob`). The job adds the date folder itself, under `raw_path`,
  `_unpacked` and `_failed`, from the run's clock, not from the name.
- **Upload the whole zip before the job runs.** A zip still being copied is read as corrupt and
  moved to `_failed`. Upload under a name starting with `.` or `_` (for example `.ABS_20261101.zip`)
  and rename it when complete: those names are skipped.
- **Name it to match `zip.glob`.** A zip no table's glob matches stays in `inbound/` untouched.
- **Never put zips in `raw_path`** and never name `zip.folder` something starting with `_` or
  holding the table's files; validation refuses it. Nothing reads `_unpacked`, `_failed` or `_backfilled`.
- A zip is taken once. The same name arriving again is moved to `_failed/<grain>/` as
  `already processed`. Reload it with a backfill (see BACKFILL_GUIDE.md).
- Several tables may share one `inbound/` folder; each takes only the zips its `glob` matches.

### `control.where`: where the recon figure is

| `where` | The recon is | Requires | Not allowed |
| --- | --- | --- | --- |
| `file` | a control file in the zip, with a header | `file`, `count` | `line` |
| `inline` | the `first` or `last` line of the data file (removed before load). Only `csv delimited text fixed_width` | `line`, `count` | `file`, `file_column` |
| `none` | none; the rows loaded are the recon | nothing | everything else except `next_run` |

| `control` field | Mandatory? | Meaning |
| --- | --- | --- |
| `file` | `where: file` | Control file pattern. `{token}` here and in `members`, or in neither |
| `file_column` | when one control file has a row per data file | The header holding the data file name (may be a pattern) |
| `count` | `file` or `inline` | `file`: a header name. `inline`: a field number from 1, or a header name of the data file |
| `sum` | optional | Same form as `count`. Needs `sum_column` |
| `sum_column` | with `sum` | A column declared under `raw_to_bronze.columns` |
| `line` | `where: inline` | `first` or `last` |
| `delimiter` | optional | Splits the control file or line. Default: the table's delimiter, else `,`; `text` and `fixed_width` split on spaces. The table's `quote` and `escape` apply to that split |
| `next_run` | optional, `proceed` | `hold`: after a failure take no other zip until it is fixed |

Four ways to say it (each is a complete `zip` block):

```yaml
# 1. one control file per data file, paired by {token}
zip:
  glob: "CM_*.zip"
  members: "cm_{token}.csv"
  control: {where: file, file: "cm_{token}.ctl", count: RECCOUNT, sum: RECSUM, sum_column: amount, delimiter: "|"}

# 2. one control file, a row per data file
zip:
  glob: "CM_*.zip"
  members: "cm_*.csv"
  on_fail: block_zip
  control: {where: file, file: "cm.ctl", file_column: FILE_NAME, count: RECCOUNT, next_run: hold}

# 3. the recon is the last line of the data file (field 2 is the count)
zip:
  glob: "CM_*.zip"
  members: "cm_*.csv"
  control: {where: inline, line: last, count: 2}

# 4. no recon: the loaded rows are the figure
zip:
  glob: "CM_*.zip"
  members: "cm_*.csv"
  control: {where: none}
```

Choose by what the sender gives you: a separate `.ctl` per file (1), one manifest (2), a trailer or
header line (3), or nothing (4). Parquet, avro, json and excel cannot carry a line, so they use 1, 2 or 4.

A declared control file that is missing fails the whole zip before anything loads. A recon count or
sum that does not match is checked before the file is placed for the pipeline, so nothing is written
to the table. The delivery moves to `_failed/<grain>/` and both `load_ledger` and `ledger_detail`
record FAILED with the control figure and the file figure. Zip, member, and control-file names match
in any case. A sum column declared `string` is cast to decimal for that sum only and is still written
as text.

**The sum column must be in the data file.** With `sum`, every data file must carry `sum_column`
(for example `TWBTRG`, a `NUM(15,2)` amount). It is looked for in the header line (csv, delimited
with a header; any case), at its declared position (headerless delimited, fixed_width), in the first
record (json), or in the file's schema (parquet, avro). If any file lacks it the whole delivery is
FAILED with `recon sum column <name> is not in <file>`, moved to `_failed/<grain>/`, and nothing of
it loads. Only the first line (or the schema) is read, so the check costs nothing on large files.

### Acknowledgement files (`.OK`)

Some senders write a companion file once a delivery is complete. A zip waits for `<zip name>.OK`
beside the zip (`BPC_GRP_260427_060000_1.ZIP.OK`). A plain file waits for `<file name>.OK`
(`TI_20261101060000AU.csv.OK`). The `.OK` is never inside the zip and is never named after a
control file. Add `acknowledge` and the delivery is taken only once that file is in the same
folder. Leave it out and nothing waits. A backfill does not wait.

| `acknowledge` field | Mandatory? | Values / default | Meaning |
| --- | --- | --- | --- |
| `wait` | **required** | `30m` `2h` `1d` (s, m, h, d) | How long after the delivery arrived (its upload time) the `.OK` may come |
| `suffix` | optional, `.OK` | starts with `.`, at most 10 characters | Added to the delivery's own name. Matched in any case (`.ok`, `.OK`) |

Each run, for each delivery:

- **all `.OK` files there:** the delivery is taken as usual; the `.OK` files move with it to
  `_unpacked/<grain>/` (or `_failed/<grain>/`), and the ledger row says `acknowledged by ...`.
- **one missing, inside `wait`:** nothing is taken; a WARNING row `archive: waiting: X.OK not arrived;
  the delivery fails after <deadline> UTC` is written, and the delivery stays in `inbound/`.
- **one missing, past `wait`:** a FAILED row `archive: acknowledgement missing: X.OK did not arrive
  within 2h of the delivery (...)`; the delivery moves to `_failed/<grain>/`. Reload it with a backfill
  once the sender confirms it.

The `.OK` never loads and is never itself a delivery. A backfill takes a delivery without waiting.
Expiry is judged when the job runs: with a `file_arrival` trigger the `.OK` arriving starts a run,
but a `.OK` that never comes is only failed by the next run, so give a delivery that must expire on
time a `schedule`.

```yaml
# BPC zip: <zip name>.OK beside the zip, and a sum over TWBTRG checked before the file is placed
zip:
  glob: "BPC_GRP_*.ZIP"                      # any case
  members: "BCAB_GRP_PRD_{token}.dat"        # {token} is the unknown stamp shared with the .ctl
  control: {where: file, file: "BCAB_GRP_PRD_{token}.ctl", count: RECCOUNT, sum: RECSUM, sum_column: TWBTRG, delimiter: "|"}
  acknowledge: {wait: 2h}                    # BPC_GRP_<stamp>.ZIP.OK
```

### `source.inbound`: plain files with the same checks

A plain (not zipped) file that needs an acknowledgement or a trailer stripped uses `inbound`
instead of `zip`, with the same `folder`, `grain`, `on_fail`, `control` and `acknowledge`. The
job moves the file into `<raw_path>/<grain>/<file name>` (a rename, no copy; a copy only when an
inline line is left out) and records it like a zip. `glob` names the data files (no `.zip`, no
`{token}`); there is no `members`, and `control.where` is `inline` or `none` (a plain file carries
no control file). A file that two inbound tables match is refused, so it is never lost.

```yaml
# TI csv: wait for TI_<stamp>AU.csv.OK, then load it as is
source:
  raw_path: ti/
  format: csv
  delimiter: ","
  inbound:
    glob: "TI_*AU.csv"
    acknowledge: {wait: 2h}
```

A plain file a table reads directly from `raw_path`, with no `inbound` block, is loaded as before.
Its ledger count is `rows_read`. It has no `recon_*` columns: those are written for a `zip` or
`inbound` delivery.

Four choices, set independently, for any format (`csv`, `delimited`, `text`, `fixed_width`, `json`,
`parquet`, `avro`, `excel`):

| Choice | Set | Left out |
| --- | --- | --- |
| What is in the file | `format`, and that format's own fields | — |
| How recon is done | `control`: `file` (a control file in a zip), `inline` (first or last row; line formats only), or `none` | `where: none`. The rows loaded are the recon: `recon_count` is the row count, and there is no sum and no recon record |
| Quarantine | `rules`, and `quarantine` to name the table. `on_fail` as in section 5 | No quarantine |
| Cue to start | `acknowledge` | The delivery is taken on the run that finds it |

`finmwbnr.20260425.160032` and `finmwbnr.20260425.160032.OK` is one sender's shape of the cue plus
a recon row. The name has no extension; `format` says what is inside. A recon row is only for
`csv`, `delimited`, `text`, and `fixed_width` (`ackdemo_finmwbnr_*`; change `format` for text or
fixed width). When that row is first, the header is the next row. `json`, `parquet`, `avro`, and
`excel` have no recon row: use `where: none` (row count) or a control file in a zip. The `.OK` cue
is the same for every format. `ackdemo_inbound_rowcount` is a regular load of any type: no cue, no
recon record, row-count recon, and quarantine rules.

## 7. Database tables (`kind: database`)

Data comes through a foreign catalog (Lakehouse Federation), so there is no raw layer and no file.
`source.yaml` needs `foreign_catalog` (and optionally `engine`). The table spec's `source:` is only:

| Field | Mandatory? | Values | Use it when |
| --- | --- | --- | --- |
| `table` | **required** | `<schema>.<table>` in the database | Always |
| `mode` | optional, `snapshot` | `snapshot` `merge` | `snapshot` (`full_refresh`) mirrors the source and keeps a removed key, closed. `merge` (`scd1`) upserts on `primary_keys`. **`merge` requires `primary_keys`** |

- Every file option (`format`, `delimiter`, `quote`, `escape`, `escape_any`, `zip`, `schema_evolution`, `path_glob`, ...) is refused:
  `database source must not set file options`. A file spec with `catalog`, `table` or `mode` is
  refused the other way.
- `columns`, `rules`, `on_fail`, quarantine and `cluster_by` work as for files. A `fail` rule
  stops the whole run, because there are no files to block.
- A database delivery runs on a `schedule`, never a `trigger`.
- Backfill is `full_refresh` only.

```yaml
source: {table: dbo.claims, mode: merge}
raw_to_bronze:
  primary_keys: [claim_id]
  columns: [{name: claim_id, type: string}, {name: status, type: string}]
```

## 8. Adding a connector: keep this guide current

Lakeflow Connect ingestions (managed SFTP, SharePoint, JDBC and other connectors) are not built.
When one is, a contributor changes the code and this guide in the same pull request. The tests in
`framework_tests/test_spec_guide.py` enforce it: they read the allowed values from `config.py`,
`sources.py` and `.schemas/table-spec.v1.json`, and fail while the guide, the JSON schema, or an
example lacks one.

Checklist for a new kind or option:

1. Code: the load strategy in `load.py`, the kind in `KINDS` and `LOAD_METHODS_BY_KIND`
   (`sources.py`), the validation in `config.py`. Remove the `fetch` refusal only for the connector built.
2. `.schemas/table-spec.v1.json`: add every new field, with its values and default.
3. This guide: a row in the kinds table (section 0), the `source.yaml` fields, a section like
   section 7 with mandatory fields, defaults and a minimal spec, and the errors it raises.
4. An example spec under `framework_examples/ingestion/sources/<new_system>/`, and
   `test_examples.py`'s expected kinds.
5. `.claude/skills/build-ingestion-spec/SKILL.md`: the questions to ask for the new kind.
6. Run `venv/bin/python -m pytest framework_tests/test_spec_guide.py`.

## Errors and the fix

| Message starts | Cause | Fix |
| --- | --- | --- |
| `delimiter is required for csv` | `csv`/`delimited` with no `delimiter` | add `delimiter` |
| `quote must be` | `quote` is not `"`, `'`, `none`, `double`, or `single` | use one of those |
| `quote, escape, and escape_any apply to` | set on `parquet`, `avro`, or `excel` | remove them; those formats already hold the value |
| `json values are quoted` | `quote: none` on `json` | use `"` or `'` |
| `json escapes with a backslash` | `escape` on `json` is not `\` | set `escape: \`, or `escape_any: true` |
| `fixed_width requires fixed_columns` | | add `fixed_columns` |
| `header_rows must be 0 or 1 for excel` / `data_address is required for excel` | | add both |
| `schema_evolution add_new_columns cannot name a fixed-width column` | | use `rescue`, or add the column to `fixed_columns` |
| `infer_schema applies to csv, delimited, json` | | remove `infer_schema` |
| `raw_to_bronze.on_fail needs rules` | `on_fail` and no rules | add rules or remove `on_fail` |
| `set on_fail in one place only` | on the table and on a rule | keep one |
| `zip.control.where must be one of file, inline, none` | | pick one |
| `zip.control.where inline does not take file` | a field from another `where` | remove it |
| `zip.control.where file needs count` | | add `count` |
| `a recon line inside the file needs a line format` | `inline` with json, parquet, avro, excel | use `file` or `none` |
| `zip.sum and sum_column go together` | one without the other | add the missing one |
| `sum_column ... must be a declared column` | | declare it under `raw_to_bronze.columns` |
| `{token} pairs a data file ...` | `{token}` in only one of `members`, `control.file` | both or neither |
| `a zip table picks its files with zip.members, not path_glob` | | remove `path_glob` |
| `a zip table is an append load` | `scd1`, `scd2`, `dedup` | use `append` |
| `set zip ... or inbound ..., not both` | both blocks set | keep one |
| `inbound.glob names the data files` | a `.zip` name or `{token}` under `inbound` | name the data file; zips use `source.zip` |
| `inbound.control.where file needs a zip` | a control file beside a plain file | use `inline` or `none`, or make it a zip |
| `acknowledge does not take of` | `of: control` or `of: data` | drop `of`; the companion is `<zip name>.OK` or `<file name>.OK` |
| `acknowledge.suffix is a file name ending` | no leading `.`, or longer than 10 | `.OK`, `.done` |
| `acknowledge.wait is how long` | `wait` missing, `0`, or not like `2h` | `30m`, `2h`, `1d` |

## After the table is live: reload, rescue, failed files

How to reload files, put rescued values back into columns, and retry failed files is in
[BACKFILL_GUIDE.md](../framework_docs/BACKFILL_GUIDE.md).

## Check your spec

```
./run.sh generate                         # validates every spec, writes the job
./run.sh check:rules <profile> <warehouse-id>   # engine check of every rule (regex compiles?)
venv/bin/python -m pytest framework_tests/test_format_matrix.py framework_tests/test_zip_examples.py
```
