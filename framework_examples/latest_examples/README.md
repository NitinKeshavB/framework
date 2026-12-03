# Latest examples: every way a file can arrive

One complete spec for each situation, written the short way. They all share the common settings
(`volume`, `glob`, `format`, the columns, the rules, the quarantine). **Only a `.OK` file or a zip adds
anything.** Copy the one that matches your delivery and change the names.

| # | Spec | What arrives |
| --- | --- | --- |
| 1 | `latest_regular_file.yaml` | A regular file: nothing to add |
| 2 | `latest_regular_file_ok.yaml` | A regular file with a .OK: add acknowledge |
| 3 | `latest_regular_file_footer_recon_ok.yaml` | A regular file with a footer recon line and a .OK |
| 4 | `latest_regular_file_header_recon_ok.yaml` | A regular file with a header recon line, a sum and a .OK |
| 5 | `latest_regular_file_custom_ok.yaml` | A regular file whose acknowledgement ends in something other than .OK |
| 6 | `latest_zip.yaml` | A zip with no control file |
| 7 | `latest_zip_control_file.yaml` | A zip with a control file for each data file |
| 8 | `latest_zip_control_file_ctl_ok.yaml` | A zip with control files and a .ctl.ok for each |
| 9 | `latest_zip_ok.yaml` | A zip with one .OK for the whole zip |
| 10 | `latest_zip_footer_recon_ok.yaml` | A zip whose data files carry a footer recon line, with a .OK |

## One spec for each file format

Each is a regular file (case 1). The settings that are particular to the format are the ones between
`format:` and the optional lines. Everything else is the same for every format.

| format | Spec | What it is |
| --- | --- | --- |
| `csv` | `latest_format_csv.yaml` | A csv file |
| `delimited` | `latest_format_delimited.yaml` | A delimited file with a pipe |
| `text` | `latest_format_text.yaml` | A text file, one line per row |
| `fixed_width` | `latest_format_fixed_width.yaml` | A fixed-width file |
| `json` | `latest_format_json.yaml` | A json lines file |
| `parquet` | `latest_format_parquet.yaml` | A parquet file |
| `avro` | `latest_format_avro.yaml` | An avro file |
| `excel` | `latest_format_excel.yaml` | An excel workbook |

A recon line inside the file (`control.where: inline`) works for `csv`, `delimited`, `text` and
`fixed_width`. `json`, `parquet`, `avro` and `excel` have no recon line: use `where: none` or a control
file in a zip. A `.OK` (`acknowledge`) and a zip work for every format.

## What to add, in one table

| You have | Add to the common settings | Where the file is read from |
| --- | --- | --- |
| A regular file | nothing | `<volume>/<raw_path>/<date>/`, as it lands. Never moved unless it fails (`_failed/`) |
| A regular file with a `.OK` | `acknowledge`, and `raw_path` | the job moves it, same name, into `<raw_path>/<date>/` once the `.OK` is there |
| A regular file with a recon line | `control: {where: inline, line: first or last, count: ...}` | a copy without the line; the original goes to `_archive/<date>/` |
| A zip | `zip: {members: ...}`, `control`, and `raw_path` | extracted into `<raw_path>/<date>/`; the zip goes to `_archive/<date>/` |
| A zip with a `.OK` | the zip settings plus `acknowledge` | as a zip, once the `.OK` is there |

`glob` is the name of the file that lands in every case: the data file, or the zip.

## Settings you may add to any of them

| Setting | Does |
| --- | --- |
| `control.date` and `control.date_format` | reads the business date from the recon into `load_business_date` (ledger and bronze); the load day when none |
| `control.name` and `control.name_value` | refuses a file whose recon does not name the file you expect |
| `acknowledge.suffix` | a companion that ends in something other than `.OK` |
| `acknowledge.of: control` | one `<control file>.OK` for each control file in a zip |
| `zip.on_fail: block_zip` | one failed file takes the whole zip out of the table |
| `on_fail` under `raw_to_bronze` | `quarantine`, `drop` and `warn` leave the file loaded and it is `WARNING`. `fail` blocks the file |
| `schema_evolution` | what a column the table does not have does: `rescue`, `add_new_columns`, `fail`, `none` |

A declared column name must match the file's header exactly, in case too. The full option list is in
`../SPEC_GUIDE.md`.

These specs are checked by a test (`framework_tests/test_latest_examples.py`): each one is valid and is
the shape its title says.
