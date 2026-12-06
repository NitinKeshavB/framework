# Spec flows

What a file spec decides, and what the framework does with each choice. The field-by-field contract is [SPEC_GUIDE.md](../framework_examples/SPEC_GUIDE.md). This page is the path.

Four figures:

1. [What a spec decides](#figure-1-what-a-spec-decides)
2. [File ingestion](#figure-2-file-ingestion)
3. [Quarantine](#figure-3-quarantine)
4. [Schema evolution](#figure-4-schema-evolution)

A database table (`kind: database`) skips figures 2 and 4. It has no file, no `schema_evolution`, and no file parking. Figure 3 still applies to its rows.

## Figure 1. What a spec decides

Each number is one choice. Leave a choice out and the default on that branch is used. The nearest place wins: table spec, then a profile (`extends`), then `source.yaml`, then the framework default.

```mermaid
flowchart TD
  start["Team writes a spec"] --> one

  one["1 Source"]
  one --> kind{"source.yaml kind"}
  kind -->|sftp_files or sharepoint_files| files["Files in a Unity Catalog volume"]
  kind -->|database| db["Foreign catalog table"]
  kind -->|cloud_files| frozen["Refused: not in the MVP"]

  files --> two["2 What the file is"]
  two --> fmt{"source.format"}
  fmt -->|csv or delimited| delim["delimiter required. quote, escape, escape_any optional"]
  fmt -->|fixed_width| fw["fixed_columns required. start from 1"]
  fmt -->|text| text["One column, value. The line is stored as written"]
  fmt -->|json| json["multiline optional. quote single allows single quotes. escape_any allows a backslash before any character"]
  fmt -->|excel| excel["header_rows 0 or 1, and data_address"]
  fmt -->|parquet or avro| binary["The file carries its own columns. quote and escape are refused"]

  delim --> three
  fw --> three
  text --> three
  json --> three
  excel --> three
  binary --> three

  three["3 How the file arrives"]
  three --> arrive{"zip, inbound, or neither"}
  arrive -->|neither| direct["Auto Loader reads raw_path. path_glob may narrow the names"]
  arrive -->|zip| zip["Zips land in volume/inbound. glob and members required. Append only"]
  arrive -->|inbound| inbound["Plain files land in volume/inbound. glob required. Append only"]

  zip --> four
  inbound --> four
  direct --> six

  four["4 Cue to start"]
  four --> ack{"acknowledge set?"}
  ack -->|no| now["Take the delivery on the run that finds it. A backfill never waits"]
  ack -->|yes| wait["Wait for the delivery's own companion: zip name plus suffix, or file name plus suffix. Default suffix .OK, any case. Never inside the zip"]
  wait --> late{"Companion here before wait?"}
  late -->|yes| now
  late -->|not yet| warning["WARNING archive waiting. The delivery stays"]
  late -->|wait passed| ackfail["FAILED. Delivery moves to _failed"]

  now --> five["5 Recon"]
  five --> recon{"control.where"}
  recon -->|omitted or none| norow["No sender figure. recon_count becomes the rows read"]
  recon -->|file| ctl["A control file in the zip, paired by token. count, and sum with sum_column"]
  recon -->|inline| line["first or last line of a csv, delimited, text, or fixed_width file. That line is left out of the file"]

  ctl --> gate["Count and sum are checked before the file is placed. A miss writes nothing"]
  line --> gate
  norow --> six
  gate --> six

  six["6 Rows and columns"]
  six --> rules{"rules set?"}
  rules -->|no, and no quarantine block| keep["Every row loads. A bad value stays in _rescued_data and warns"]
  rules -->|yes| action["on_fail: quarantine, drop, warn, or fail. One place only"]
  action --> evo["schema_evolution: rescue, add_new_columns, fail, or none"]
  evo --> load{"load_type"}
  keep --> load
  load -->|append, the file default| bronze["Rows append. Auto Loader does not read a file twice"]
  load -->|scd1| scd1["Latest row per primary_keys, ordered by watermark_column"]
  load -->|scd2| scd2["Every version kept"]
  db --> load
```

### What each option does

| Option | When you set it | When you leave it out |
| --- | --- | --- |
| `source.yaml` `kind` | `sftp_files` or `sharepoint_files` read a volume. `database` reads a foreign table. `cloud_files` is refused | Required on the source |
| `format` | How the bytes are read | Required for a file |
| `delimiter` | Separator for `csv` and `delimited`. A `.dat` is delimited only when you say so | Required for those two formats |
| `header` | `false`: the first line is data | `true` |
| `quote` | `"` or `'` wraps a field so a delimiter inside it stays one column. `none` leaves the marks as text | The reader keeps its default |
| `escape` | The character that escapes a quote. `none` writes the quote twice (`""` or `''`) | With `quote` set, a backslash. Otherwise the reader default |
| `escape_any` | That character escapes the next character, not only a quote. On `json`, a backslash may precede any character | `false` |
| `fixed_columns` | Name, start (from 1), and length | Required for `fixed_width` |
| `header_rows`, `data_address` | Excel sheet and whether row 1 is names | Required for `excel` |
| `multiline` | A JSON record spans lines | `false` |
| `infer_schema` | `strings` or `typed`, only for `csv`, `delimited`, `json` with no declared columns. It belongs under `source` | `typed`. Declared `columns` refuse it |
| `path_glob` | Only some names in the folder | Every file Auto Loader lists. Refused on a zip or inbound table |
| `schema_evolution` | See [figure 4](#figure-4-schema-evolution) | `rescue` |
| `expect_file` | `false`: a scheduled run with no file is not a failure | `true` on a scheduled delivery |
| `file_events` | Auto Loader uses managed file events | Directory listing |
| `max_files_per_trigger` | Cap files in one update | 1000 |
| `zip.glob`, `zip.members` | Which zips, and which members of each. `{token}` pairs a member with its control file. Names match in any case | No zip. The volume is read directly |
| `inbound.glob` | The plain file's name. Not a `.zip`, no `{token}` | No inbound gate |
| `zip.folder` / `inbound.folder` | Where deliveries land | `inbound` |
| `grain` | Date folder under `raw_path`: `day`, `minute`, or `month` | From the delivery schedule |
| `on_fail` under `zip` | `block_zip`: one failed file takes the whole zip out of bronze and quarantine | `continue` |
| `acknowledge.wait` | How long to wait for `<zip name>.OK` or `<file name>.OK`, then fail | No wait |
| `acknowledge.suffix` | Companion ending, any case | `.OK` |
| `control.where` | `file`, `inline`, or `none` | `none` |
| `control.count` / `sum` / `sum_column` | The sender's figures. `sum_column` must be a declared column. A string column is cast for the sum and stored as text | No sum. Count is required for `file` and `inline` |
| `control.date` / `date_format` | Business date kept on the row and the ledger. A value that is not a date in that format fails the delivery | The day the row was loaded. Format `dd/MM/yyyy` when `date` is set |
| `control.name` / `name_value` | The control must name this file, trimmed, any case. Anything else fails the delivery | The file name is not checked |
| `control.delimiter` | Splits the control line. The table's `quote` and `escape` apply | The table delimiter, else a comma. `text` and `fixed_width` split on spaces |
| `control.next_run` | `hold`: no other zip for that table while one is FAILED | `proceed` |
| `columns` | Fixes names and types. A value that does not fit goes to `_rescued_data` | Inferred after the first load |
| `rules` | Boolean SQL. A row that fails one is judged by `on_fail` | No declared checks |
| `raw_to_bronze.on_fail` | `quarantine`, `drop`, `warn`, or `fail` for every rule and the added checks. Not also on a rule | `quarantine` when rules exist |
| `quarantine.schema` / `table` | Where rejected rows go | `<bronze schema>` and `<bronze table>_qrntn`, and only when rules or a quarantine block exist |
| `load_type` | `append`, `scd1`, `scd2`. `full_refresh` is for database tables | `append` for files. `scd1` when `dedup: true` |
| `primary_keys`, `watermark_column` | Required for `scd1` and `scd2`. The watermark must be a declared column | Not used on an append |
| `delete_when` | `scd1` only. A matching row is kept and flagged `_is_deleted` | Rows are not flagged deleted |

`quote`, `escape`, and `escape_any` change the load of `csv` and `delimited`. On `text` and `fixed_width` they only change how a control or inline line is split. `parquet`, `avro`, and `excel` refuse them.

## Figure 2. File ingestion

A zip or an inbound file is gated before the pipeline sees it. A file already in `raw_path` starts at step 3.

```mermaid
flowchart TD
  land["File lands in the volume"] --> where{"Where?"}

  where -->|raw_path, no zip or inbound| read
  where -->|volume/inbound zip| zipok{"acknowledge set?"}
  where -->|volume/inbound plain file| fileok{"acknowledge set?"}

  zipok -->|no| unzip
  zipok -->|yes, companion missing, still inside wait| hold["Leave the zip. WARNING archive waiting"]
  zipok -->|yes, wait passed| failed["Move to _failed. FAILED on load_ledger and ledger_detail"]
  zipok -->|companion beside the zip| unzip

  fileok -->|no| place
  fileok -->|yes, companion missing, still inside wait| hold
  fileok -->|yes, wait passed| failed
  fileok -->|companion beside the file| place

  unzip["1 Unpack. Match glob, members, and the control file in any case"]
  unzip --> badzip{"Zip readable, control present, name matches?"}
  badzip -->|no| failed
  badzip -->|yes| check

  place["1 Move the plain file into raw_path/grain"]
  place --> check

  check{"2 control count or sum set?"}
  check -->|none| read
  check -->|yes| match{"Count and sum match the file?"}
  match -->|no| failed
  match -->|yes| read

  read["3 Pipeline reads the file once into a private staged table"]
  read --> rows["4 Each row is judged. Figure 3"]
  rows --> cols["5 A new column is judged. Figure 4"]
  cols --> bronze[("Bronze")]
  cols --> qr[("Quarantine")]
```

The recon check reads the file before the rename into the path the pipeline reads. A miss leaves nothing for the pipeline. A backfill does not wait for the companion file, and it still checks the count and sum.

`ledger_detail` keeps `recon_where`, `recon_source`, `recon_count`, `recon_sum`, `recon_actual_count`, and `recon_actual_sum`. A zip row starts with `archive:`.

## Figure 3. Quarantine

Rules run once, while the file is staged. The result is stored on the row as `_dq_result`, so a later change to a rule does not reclassify rows already read.

```mermaid
flowchart TD
  row["Staged row"] --> any{"Any rule fails?"}
  any -->|no| pass["pass"]
  any -->|yes| act{"The failing rule's on_fail"}

  act -->|warn| pass
  act -->|drop| drop["drop. The row is discarded. It is not in bronze or quarantine"]
  act -->|quarantine| qrow["quarantine"]
  act -->|fail| frow["fail. This row, and every row of its file, stays out of bronze"]

  pass --> bronze[("Bronze")]
  qrow --> qt[("Quarantine table. failed_rules names the rules")]
  frow --> qt
  frow --> park["The file moves to volume/_failed. The job fails. Other files in the run still load"]

  none{"No rules and no quarantine block?"}
  none -->|yes| bronze
```

What `on_fail` does to one row:

| `on_fail` | The row | The file | The job |
| --- | --- | --- | --- |
| `quarantine` | Goes to the quarantine table. Good rows of the same file load | Stays and is read | Succeeds |
| `drop` | Discarded. Kept nowhere | Stays | Succeeds. The drop is only a count |
| `warn` | Loads. The failure is only counted | Stays | Succeeds |
| `fail` | Bad rows go to quarantine. No row of that file reaches bronze | Parked in `_failed` after the run | Fails after the other files load |

The framework adds checks that follow the table's `on_fail`: `not_null_<key>` for each key, `cast_<column>` for each declared column, and `schema_conformance` when a value does not fit its column. `new_columns` does not follow `on_fail`. It only warns, and only when `schema_evolution` is `rescue`.

A table with no rules and no `quarantine` block has no quarantine table. A value that does not fit its column stays in `_rescued_data` and the row loads, with a warning. The exception is an `scd1` or `scd2` row with a null key or watermark: that row is dropped, because Auto CDC cannot apply it.

Set `on_fail` on the table or on each rule, not both. The default quarantine name is `<bronze table>_qrntn`. A spec may name another table, as `abs_tax` does with `gl_tax_rejects`.

## Figure 4. Schema evolution

This is a column the table does not have. A value that does not fit a column the table does have is [figure 3](#figure-3-quarantine) (`schema_conformance`), not this figure.

`schema_evolution` applies to every volume format except `yaml`. `fixed_width` and `text` refuse `add_new_columns`: a new column needs a start and a length, or `rescue` to keep the extra text.

```mermaid
flowchart TD
  file["File has a column the table does not"] --> mode{"source.schema_evolution"}

  mode -->|rescue, the default| rescue["Values go to _rescued_data. The row loads. The schema stays"]
  rescue --> warn["ledger_detail WARNING, new_columns. The check only warns, whatever on_fail says"]

  mode -->|add_new_columns| add["The update stops once. The retry reads the new column"]
  add --> added["The column is text until the spec declares a type. infer_columns_refresh registers it"]

  mode -->|fail| stop["The update stops. Nothing from the run loads"]
  stop --> parked["FAILED schema drift. The job parks the file in _failed. Add the column, deploy, backfill mode=failed"]

  mode -->|none| ignore["The column is ignored. The row loads without it"]
```

| `schema_evolution` | The new column | The row | What you do next |
| --- | --- | --- | --- |
| `rescue` | Kept in `_rescued_data` | Loads | Add the column to the spec, deploy, run once, then backfill `mode=rescue` to put the rescued values back |
| `add_new_columns` | Becomes a bronze column | Loads on the retry | Declare it, so it is not left as text |
| `fail` | Not loaded | The run loads nothing | Add the column, deploy, backfill `mode=failed` |
| `none` | Thrown away | Loads | Nothing, if the column should be ignored |

`source.infer_schema` is a different choice. It types a `csv`, `delimited`, or `json` file that declares no columns: `typed` lets Auto Loader choose, `strings` keeps every column text. It is refused once `columns` are declared. Under `raw_to_bronze` it is not read.
