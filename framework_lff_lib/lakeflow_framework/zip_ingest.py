"""Zipped deliveries: extract the files a table reads, check their recon, and account for every zip.

A job whose tables receive zips runs ``unpack_zips`` before the pipeline and ``reconcile_zips``
after it. Nothing else changes: the pipeline reads the extracted files as it reads any file.

Unpack, for each zip in ``<volume>/<zip.folder>/`` that a table's ``zip.glob`` matches:

- A corrupt, truncated, or encrypted zip, or one holding another zip, fails. So does a declared
  control file that is missing, or one that cannot be tied to its data file. Nothing from that zip
  is written, and it moves to ``<volume>/_failed/<grain>/``.
- Otherwise every data member is written to ``<raw_path>/<grain>/<member>``: to a hidden
  name first, renamed once complete, so the pipeline never sees half a file. An inline recon line is
  left out of the file. The zip moves to ``<volume>/_archive/<grain>/`` with a manifest
  (``<zip>.json``) holding each file's recon.
- A zip extracted before (by name, from the ledger) is not extracted again: it moves to
  ``_failed/<grain>/`` as ``already processed``. A failed zip whose files loaded is reloaded with
  backfill, which deletes those files' earlier rows first.
- With ``control.next_run: hold``, while a zip's latest row is FAILED no other zip for that table
  is taken; they stay in the inbound folder.

Recon, after the pipeline, compares each file's control count (and sum) with what the pipeline
read, records it on the file's ledger row, and with ``zip.on_fail: block_zip`` takes every file of
a zip that did not reconcile out of bronze and quarantine. Any failure fails the job.

A table with ``source.inbound`` instead receives plain data files there (no zip): each one is taken
the same way, moved into ``<raw_path>/<grain>/`` under its own name, and accounted for the same way.

With ``acknowledge``, a delivery is taken only once its own acknowledgement file is beside it:
``<zip name>.OK`` for a zip, or ``<data file name>.OK`` for a plain file (``.OK`` unless ``suffix``
is set; any case). It is never inside the zip and never named after a control file. Until ``wait``
has passed since the delivery arrived, each run records it ``waiting`` (a FAILED row, since the delivery is not complete) and leaves
it; after that it fails every run, and stays in place, until the file arrives. Without ``acknowledge`` nothing is looked for. A
backfill does not wait.

A control count or sum is checked before the file is renamed into the raw path. A miss leaves
nothing for the pipeline, moves the delivery to ``_failed``, and records FAILED on ``load_ledger``
and ``ledger_detail``. A string sum column is cast to decimal for that check only. Zip, member,
and control-file names match in any case. ``quote`` and ``escape`` on the spec are used for that
check and for the load, so a quoted field is counted the way it will be read.

When the recon has a ``sum_column``, every data file must have that column, or the whole delivery
fails before any file is left in the raw path.

The grain is the run's clock in UTC: ``yyyymmddhhmi``, ``yyyymmdd``, or ``yyyymm`` (see
``config.schedule_grain``). Every row is written to ``ledger_detail`` under an update id that
starts with ``zip-``; the hook's rows are not touched.
"""

from __future__ import annotations

import csv
import dataclasses
import fnmatch
import json
import logging
import os
import re
import shutil
import time
import zipfile
from collections.abc import Callable, Iterable
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import ROUND_HALF_UP, Context, Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from lakeflow_framework.config import (
    ARCHIVE_FOLDER,
    FAILED_FOLDER,
    GRAIN_FORMAT,
    LEGACY_ARCHIVE_FOLDER,
    SRC_FILE_PATH,
    TOKEN,
    Acknowledge,
    Control,
    PipelineConfig,
    reader_quote_escape,
)
from lakeflow_framework.failed_files import plain_path, volume_root
from lakeflow_framework.pipeline_metrics import (
    _DETAIL_SUMS,
    detail_value,
    effective_run_as,
)
from lakeflow_framework.sqlnames import require_catalog, sql_string
from lakeflow_framework.sqlnames import spark_rows as _rows

log = logging.getLogger(__name__)

ZIP_UPDATE = "zip-"
ARCHIVE = "archive: "
HELD = ARCHIVE + "held: "
ALREADY = ARCHIVE + "already processed: "
WAITING = ARCHIVE + "waiting: "
ACK_MISSING = ARCHIVE + "acknowledgement missing: "
UNMATCHED = ARCHIVE + "not matched: "
EXTRACTED = ARCHIVE + "extracted "
NOT_LOADED = "not loaded: "
RECON_COLUMNS = (
    "recon_where",
    "recon_source",
    "recon_count",
    "recon_sum",
    "recon_actual_count",
    "recon_actual_sum",
)
_RECON_TYPES = {
    "recon_count": "BIGINT",
    "recon_actual_count": "BIGINT",
    "recon_sum": "DECIMAL(38,9)",
    "recon_actual_sum": "DECIMAL(38,9)",
}
_SUM_SCALE = Decimal("0.000000001")
# A sum is checked to this many decimal places: the control's and the file's are both rounded to it.
SUM_PLACES = 5
_SUM_PLACE = Decimal(1).scaleb(-SUM_PLACES)
# room for any sum a control can hold, so rounding never overflows the default 28 digits
_SUM_COMPARE = Context(prec=80, rounding=ROUND_HALF_UP)
_CHUNK = 1 << 20
_IN_LIST = 500
# The hook writes a file's row as its update ends, which can be a little after the job task sees
# the update finish.
# How often unpack_zips looks again for an acknowledgement a delivery is waiting for.
ACK_POLL_SECONDS = 60
SETTLE_TRIES = 4
SETTLE_SECONDS = 15
# A bound on the load time for the recon sum: the tables are clustered on _ingest_timestamp.
LOAD_TIME_SLACK = timedelta(minutes=10)


class ZipFailure(RuntimeError):
    """A zip, or a file from one, failed. Every one already has its ledger row."""


class _Refused(Exception):
    """This zip cannot be taken; ``where`` is ``failed`` (moved aside) or ``inbound`` (left)."""

    def __init__(
        self,
        message: str,
        *,
        where: str = "failed",
        source: str | None = None,
        recon_count: int | None = None,
        recon_sum: str | None = None,
        actual_count: int | None = None,
        actual_sum: str | None = None,
        member: str | None = None,
    ):
        super().__init__(message)
        self.where = where
        self.source = source
        self.recon_count = recon_count
        self.recon_sum = recon_sum
        self.actual_count = actual_count
        self.actual_sum = actual_sum
        self.member = member  # the file that did not pass, when one file is to blame
        self.members: list[Member] | None = None  # every file the delivery was to place


@dataclass
class Member:
    """One data file extracted for one table, and what its recon says."""

    member: str
    path: str
    recon_where: str
    recon_source: str | None = None
    recon_count: int | None = None
    recon_sum: str | None = None
    recon_line: str | None = None
    business_date: str | None = None  # the control's business date, as YYYY-MM-DD
    # What the file itself held when it was checked against its control, before it was placed for the
    # pipeline: its row count and the sum of the control's sum column.
    verified_count: int | None = None
    verified_sum: str | None = None
    # Why this file was not placed, for a delivery that was refused. Written to its own ledger row.
    problem: str | None = None


@dataclass
class Outcome:
    """What happened to one zip for one table."""

    pipeline_id: str
    zip_name: str
    path: str
    status: str
    message: str
    grain: str
    members: list[Member] = field(default_factory=list)
    recon_where: str | None = None
    recon_source: str | None = None
    recon_count: int | None = None
    recon_sum: str | None = None
    recon_actual_count: int | None = None
    recon_actual_sum: str | None = None


# --------------------------------------------------------------------------------------- names


def grain_stamp(config: PipelineConfig, now: datetime) -> str:
    return now.astimezone(UTC).strftime(GRAIN_FORMAT[config.zip.grain])


def _match(name: str, pattern: str) -> bool:
    """A file name against a glob, in any case. ``{token}`` is not special here."""

    return fnmatch.fnmatchcase(name.casefold(), pattern.casefold())


def _pattern(glob: str) -> re.Pattern[str]:
    """``glob`` as a regex; ``{token}`` becomes a group, so two names can be paired on it.

    The match ignores case. The captured token keeps the case of the name it came from.
    """

    head, token, tail = glob.partition(TOKEN)
    body = fnmatch.translate(head)[4:-3]
    if token:
        body += "(?P<token>.+?)" + fnmatch.translate(tail)[4:-3]
    return re.compile(f"(?s:{body})\\Z", re.IGNORECASE)


def _token(glob: str, name: str) -> str | None:
    found = _pattern(glob).match(name)
    if not found:
        return None
    return found.groupdict().get("token") or ""


def inbound_folder(config: PipelineConfig) -> Path:
    root = volume_root(config.path)
    if root is None:
        raise ValueError(f"{config.pipeline_id}: raw_path {config.path} is not in a volume")
    return root / config.zip.folder


def _aside(config: PipelineConfig, folder: str, grain: str, name: str) -> Path:
    """Where a delivery's file goes in ``<volume>/<folder>/<grain>/``: always under its own name. A
    file already there under that name is replaced by ``_move`` (or is the file itself)."""

    return volume_root(config.path) / folder / grain / name


def _member_target(config: PipelineConfig, grain: str, member: str) -> Path:
    """Where a file goes: ``<raw_path>/<grain>/<its own name>``. A file taken from a zip keeps the
    name it has in the zip; the ledger and the zip's manifest say which zip it came from."""

    return Path(config.path.rstrip("/")) / grain / member


def _taken_already(config: PipelineConfig, target: Path) -> str:
    """Why a file is refused when its path is already there: it was never overwritten."""

    message = f"already processed: {target}"
    if config.zip.packed:
        message += (
            ". Files keep the name they have in the zip, so a second delivery with a file of the "
            "same name cannot go into the same date folder; the earlier file was left as it was"
        )
    return message


def _listed(names: list[str], limit: int = 6) -> str:
    """Names for a message: the first few, and how many more."""

    if not names:
        return "no files"
    shown = ", ".join(names[:limit])
    return shown + (f" and {len(names) - limit} more" if len(names) > limit else "")


def _is_ack(name: str, tables: Iterable[PipelineConfig]) -> bool:
    upper = name.upper()
    return any(
        c.zip.acknowledge is not None and upper.endswith(c.zip.acknowledge.suffix.upper())
        for c in tables
    )


@dataclass
class Inbound:
    """One listing of the inbound folders: the deliveries waiting, with the tables each feeds, and
    every name in each folder (upper case), so an acknowledgement file is a set lookup."""

    deliveries: dict[Path, list[PipelineConfig]] = field(default_factory=dict)
    names: dict[Path, dict[str, str]] = field(default_factory=dict)
    # Files no table's glob takes (and that are not an acknowledgement or still being uploaded),
    # with the tables that read the folder: nothing would ever say why they are not loaded.
    unmatched: list[tuple[Path, list[PipelineConfig]]] = field(default_factory=list)
    # Folders two levels below the inbound folder that hold files. Deliveries are read from the
    # inbound folder and from the folders directly inside it (a date folder, say), and nothing
    # deeper, so what is further down would otherwise be missed in silence.
    folders: list[tuple[Path, list[str], list[PipelineConfig]]] = field(default_factory=list)
    # Acknowledgement files with no delivery in their folder: left from a delivery that has gone, or
    # sent for one that has not come. Either way one would release a delivery it was not sent for.
    orphans: list[tuple[Path, list[PipelineConfig]]] = field(default_factory=list)

    def has(self, folder: Path, name: str) -> bool:
        return name.upper() in self.names.get(folder, {})

    def path(self, folder: Path, name: str) -> Path:
        return folder / self.names[folder][name.upper()]


def _scan_folder(
    found: Inbound, folder: Path, tables: list[PipelineConfig], *, depth: int = 0
) -> None:
    """One folder of deliveries: the inbound folder itself (depth 0) or a folder directly inside
    it (depth 1, such as ``inbound/20261101/``). An acknowledgement is looked for beside its
    delivery, so each folder keeps its own listing."""

    names: dict[str, str] = {}
    acks: list[Path] = []
    for entry in sorted(os.scandir(folder), key=lambda item: item.name):
        if entry.name.startswith((".", "_")):
            continue
        if entry.is_dir():
            if depth == 0:
                _scan_folder(found, Path(entry.path), tables, depth=1)
            else:
                held = sorted(
                    e.name
                    for e in os.scandir(entry.path)
                    if e.is_file() and not e.name.startswith((".", "_"))
                )
                if held:
                    found.folders.append((Path(entry.path), held, tables))
            continue
        if not entry.is_file():
            continue
        names[entry.name.upper()] = entry.name
        if _is_ack(entry.name, tables):
            acks.append(Path(entry.path))
            continue
        matched = [c for c in tables if _match(entry.name, c.zip.glob)]
        if matched:
            found.deliveries[Path(entry.path)] = matched
        else:
            found.unmatched.append((Path(entry.path), tables))
    found.names[folder] = names
    if acks and not any(delivery.parent == folder for delivery in found.deliveries):
        found.orphans.extend((ack, tables) for ack in acks)


def scan_inbound(configs: list[PipelineConfig]) -> Inbound:
    """List each inbound folder, and the folders directly inside it, once. A hidden name (``.`` or
    ``_``) is still being uploaded, and an acknowledgement file is never a delivery."""

    found = Inbound()
    folders: dict[Path, list[PipelineConfig]] = {}
    for config in configs:
        if config.zip is not None:
            folders.setdefault(inbound_folder(config), []).append(config)
    for folder, tables in folders.items():
        if folder.is_dir():
            _scan_folder(found, folder, tables)
    return found


def find_zips(configs: list[PipelineConfig]) -> dict[Path, list[PipelineConfig]]:
    """Every delivery waiting in an inbound folder, with the tables whose glob matches it."""

    return scan_inbound(configs).deliveries


# ------------------------------------------------------------------------------------- recon


def _number(value: str, what: str, *, whole: bool) -> Decimal:
    try:
        number = Decimal(value.strip())
    except InvalidOperation:
        raise _Refused(f"{what} is not a number: {value.strip()!r}") from None
    if whole and number != number.to_integral_value():
        raise _Refused(f"{what} is not a whole number: {value.strip()!r}")
    return number


def _field(fields: list[str], header: list[str] | None, pick: str | int, what: str) -> str:
    if isinstance(pick, int):
        if pick > len(fields):
            raise _Refused(f"{what} has {len(fields)} field(s), not field {pick}")
        return fields[pick - 1]
    names = [name.strip() for name in header or []]
    if pick not in names:
        raise _Refused(f"{what} has no column {pick}")
    index = names.index(pick)
    if index >= len(fields):
        raise _Refused(f"{what} has no value for {pick}")
    return fields[index]


def _csv_kwargs(quote: str | None, escape: str | None) -> dict[str, Any]:
    """csv.reader settings for a spec's quote and escape. Empty keeps the reader's default."""

    if quote is None and escape is None:
        return {}
    kwargs: dict[str, Any] = {}
    if quote == "":
        kwargs["quotechar"] = "\0"
    elif quote:
        kwargs["quotechar"] = quote
    if escape == "" or (escape and escape == (quote or '"')):
        kwargs["doublequote"] = True
        kwargs["escapechar"] = None
    elif escape:
        kwargs["doublequote"] = False
        kwargs["escapechar"] = escape
    return kwargs


def _split(
    line: str, delimiter: str | None, quote: str | None = None, escape: str | None = None
) -> list[str]:
    if delimiter is None and quote is None and escape is None:
        return line.split()
    return next(csv.reader([line], delimiter=delimiter or " ", **_csv_kwargs(quote, escape)), [])


def _fields(config: PipelineConfig, line: str, delimiter: str | None) -> list[str]:
    quote, escape = reader_quote_escape(config)
    return _split(line, delimiter, quote, escape)


def _relax_json(line: str, *, single: bool, escape_any: bool) -> str:
    """Turn one JSON line into text ``json.loads`` accepts.

    ``single`` allows a string in single quotes. ``escape_any`` turns a backslash before any
    character into that character, while the standard JSON escapes stay escapes.
    """

    out: list[str] = []
    i = 0
    n = len(line)
    quote: str | None = None
    while i < n:
        char = line[i]
        if quote is None:
            if single and char == "'":
                quote = "'"
                out.append('"')
            elif char == '"':
                quote = '"'
                out.append(char)
            else:
                out.append(char)
            i += 1
            continue
        if char == "\\" and i + 1 < n:
            nxt = line[i + 1]
            standard = nxt in '"\\/bfnrt' or (nxt == "u" and i + 6 <= n)
            if standard:
                take = 6 if nxt == "u" else 2
                piece = line[i : i + take]
                if quote == "'":
                    piece = piece.replace('"', '\\"')
                out.append(piece)
                i += take
                continue
            if escape_any or (quote == "'" and nxt == "'"):
                out.append('\\"' if nxt == '"' else "\\\\" if nxt == "\\" else nxt)
                i += 2
                continue
        if char == quote:
            out.append('"')
            quote = None
        elif quote == "'" and char == '"':
            out.append('\\"')
        else:
            out.append(char)
        i += 1
    return "".join(out)


def _json_record(line: str, config: PipelineConfig) -> Any:
    if config.quote == "'" or config.escape_any:
        line = _relax_json(line, single=config.quote == "'", escape_any=config.escape_any)
    return json.loads(line)


def _recon_values(
    control: Control, fields: list[str], header: list[str] | None, what: str
) -> tuple[int, str | None]:
    count = _number(
        _field(fields, header, control.count, what), f"{what} {control.count}", whole=True
    )
    total = None
    if control.sum is not None:
        total = _number(
            _field(fields, header, control.sum, what), f"{what} {control.sum}", whole=False
        )
    return int(count), (str(total) if total is not None else None)


def _business_date(
    control: Control, fields: list[str], header: list[str] | None, what: str
) -> str | None:
    """The business date a control states, as YYYY-MM-DD, or None when the spec asks for none. A
    value that is not a date in the format fails the delivery, naming it."""

    if control.date is None:
        return None
    from lakeflow_framework.config import DATE_FORMAT, date_pattern

    fmt = control.date_format or DATE_FORMAT
    raw = _field(fields, header, control.date, what).strip().strip("\"'").strip()
    try:
        return datetime.strptime(raw, date_pattern(fmt)).date().isoformat()
    except ValueError:
        raise _Refused(f"{what} {control.date} is not a date written as {fmt}: {raw!r}") from None


def _check_name(control: Control, fields: list[str], header: list[str] | None, what: str) -> None:
    """Refuse a control that does not say it is the file this table expects."""

    if control.name is None:
        return
    said = _field(fields, header, control.name, what).strip().strip("\"'").strip()
    if said.casefold() != (control.name_value or "").strip().casefold():
        raise _Refused(
            f"{what} {control.name} says {said!r}, not {control.name_value!r}: this is not the "
            "file this table expects"
        )


def _control_rows(
    raw: bytes, control: Control, name: str, config: PipelineConfig
) -> list[dict[str, str]]:
    text = raw.decode("utf-8-sig", errors="replace")
    delimiter = control.delimiter or config.delimiter or ","
    quote, escape = reader_quote_escape(config)
    lines = [
        line
        for line in csv.reader(text.splitlines(), delimiter=delimiter, **_csv_kwargs(quote, escape))
        if any(c.strip() for c in line)
    ]
    if not lines:
        raise _Refused(f"control file {name} is empty")
    header = [column.strip() for column in lines[0]]
    for wanted in (control.count, control.sum, control.file_column, control.date, control.name):
        if wanted is not None and wanted not in header:
            raise _Refused(f"control file {name} has no column {wanted}")
    rows = [
        dict(zip(header, (value.strip() for value in line), strict=False)) for line in lines[1:]
    ]
    if not rows:
        raise _Refused(f"control file {name} has a header and no row")
    return rows


def _pair_controls(
    config: PipelineConfig, data: list[str], controls: dict[str, bytes]
) -> dict[str, tuple[str, dict[str, str]]]:
    """Each data member's control file and row. Refuses a data file with none, a control file or
    row that pairs to no data file, and a row that cannot be tied to one file."""

    control = config.zip.control
    paired: dict[str, tuple[str, dict[str, str]]] = {}
    by_control: dict[str, list[str]] = {}
    if TOKEN in config.zip.members:
        tokens = {name: _token(control.file, name) for name in controls}
        for member in data:
            token = _token(config.zip.members, member)
            mine = [
                name
                for name, value in tokens.items()
                if (value or "").casefold() == (token or "").casefold()
            ]
            if not mine:
                raise _Refused(
                    "recon file missing: " + control.file.replace(TOKEN, token or ""),
                    source=control.file.replace(TOKEN, token or ""),
                )
            if len(mine) > 1:
                raise _Refused(
                    f"more than one control file for {member}: {', '.join(sorted(mine))}"
                )
            by_control.setdefault(mine[0], []).append(member)
    else:
        if not controls:
            raise _Refused(f"recon file missing: {control.file}", source=control.file)
        if len(controls) > 1:
            raise _Refused(
                f"more than one control file matches {control.file}: {', '.join(sorted(controls))}"
            )
        by_control[next(iter(controls))] = list(data)
    for name in controls:
        if name not in by_control:
            raise _Refused(f"control file {name} has no data file")
    for name, members in by_control.items():
        rows = _control_rows(controls[name], control, name, config)
        if control.file_column is None:
            if len(rows) != 1 or len(members) != 1:
                raise _Refused(
                    f"control file {name} has {len(rows)} row(s) for {len(members)} file(s); "
                    "name its file column (control.file_column) to tie each row to a file"
                )
            paired[members[0]] = (name, rows[0])
            continue
        unused = list(range(len(rows)))
        for member in members:
            hits = [i for i in unused if _match(member, rows[i][control.file_column])]
            if len(hits) != 1:
                raise _Refused(f"control file {name} has {len(hits)} row(s) for {member}")
            unused.remove(hits[0])
            paired[member] = (name, rows[hits[0]])
        if unused:
            names = ", ".join(rows[i][control.file_column] for i in unused)
            raise _Refused(f"control file {name} names file(s) not in the zip: {names}")
    return paired


# ------------------------------------------------------------------------------------ writing


def _header_cleaner(config: PipelineConfig) -> Callable[[bytes], bytes] | None:
    """A function that trims the blanks around each column name of a csv or delimited header line,
    or None for a file with no header line to clean.

    A name padded with blanks (``CLAIM_YEAR_IND`` followed by spaces, as a fixed-width extract writes
    its last column) cannot become a column of a Delta table, so the pipeline would stop on it. The
    line is left exactly as it was when no name needs trimming. The file as the sender wrote it is
    archived untouched; only the copy the pipeline reads has the trimmed header."""

    if config.file_format not in ("csv", "delimited") or not config.header:
        return None
    delimiter = config.delimiter or ","

    def clean(line: bytes) -> bytes:
        bom = b"\xef\xbb\xbf" if line.startswith(b"\xef\xbb\xbf") else b""
        body = line[len(bom) :].rstrip(b"\r\n")
        ending = line[len(bom) + len(body) :]
        try:
            fields = _fields(config, body.decode("utf-8"), delimiter)
        except (UnicodeDecodeError, ValueError):
            return line
        names = [field.strip() for field in fields]
        if names == fields:
            return line
        cells = [
            '"' + name.replace('"', '""') + '"' if delimiter in name or '"' in name else name
            for name in names
        ]
        return bom + delimiter.join(cells).encode("utf-8") + ending

    return clean


def _copy(
    source: Any,
    target: Any,
    skip: str | None,
    clean_header: Callable[[bytes], bytes] | None = None,
) -> tuple[bytes, bytes]:
    """Copy a member, leaving out its ``first`` or ``last`` line. Returns that line and the first
    line written (the data's header). ``clean_header`` rewrites the header line as it is written."""

    def written(header: bytes) -> bytes:
        return clean_header(header) if clean_header is not None else header

    if skip is None:
        if clean_header is not None:
            target.write(written(source.readline()))
        shutil.copyfileobj(source, target, _CHUNK)
        return b"", b""
    if skip == "first":
        line = source.readline()
        header = source.readline()
        target.write(written(header))
        shutil.copyfileobj(source, target, _CHUNK)
        return line, header
    held, blanks, header = b"", [], None
    for line in source:
        if not line.strip():
            blanks.append(line)
            continue
        if held:
            target.write(written(held) if held is header else held)
            target.writelines(blanks)
        blanks, held = [], line
        if header is None:
            header = line
    return held, (header if header is not held else b"")


def _stage_member(
    archive: zipfile.ZipFile,
    info: zipfile.ZipInfo,
    target: Path,
    skip: str | None,
    clean_header: Callable[[bytes], bytes] | None = None,
) -> tuple[Path, bytes, bytes]:
    """Copy one member to a hidden ``.part`` file. The caller renames it once the recon matches."""

    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_name(f".{target.name}.part")
    try:
        with archive.open(info) as source, open(partial, "wb") as out:
            line, header = _copy(source, out, skip, clean_header)
    except Exception:
        partial.unlink(missing_ok=True)
        raise
    return partial, line, header


def _inline(config: PipelineConfig, member: Member, line: bytes, header: bytes) -> None:
    control = config.zip.control
    text = line.decode("utf-8-sig", errors="replace").rstrip("\r\n")
    if not text.strip():
        raise _Refused(f"{member.member} has no {control.line} line to reconcile")
    delimiter = control.delimiter or (
        config.delimiter if config.file_format != "fixed_width" else None
    )
    if config.file_format in ("csv", "delimited") and delimiter is None:
        delimiter = ","
    names = None
    if header and config.header:
        names = _fields(
            config, header.decode("utf-8-sig", errors="replace").rstrip("\r\n"), delimiter
        )
    what = f"{control.line} line of {member.member}"
    fields = _fields(config, text, delimiter)
    member.recon_count, member.recon_sum = _recon_values(control, fields, names, what)
    _check_name(control, fields, names, what)
    member.business_date = _business_date(control, fields, names, what)
    member.recon_line = text


def _open(path: Path) -> zipfile.ZipFile:
    try:
        archive = zipfile.ZipFile(path)
    except (zipfile.BadZipFile, OSError, EOFError) as error:
        raise _Refused(f"corrupt or truncated zip: {error}") from None
    for info in archive.infolist():
        if info.flag_bits & 0x1:
            archive.close()
            raise _Refused(f"encrypted zip: {info.filename}")
        if not info.is_dir() and info.filename.lower().endswith(".zip"):
            archive.close()
            raise _Refused(f"zip inside a zip: {info.filename}")
    return archive


def _plan(
    config: PipelineConfig, archive: zipfile.ZipFile
) -> tuple[list[zipfile.ZipInfo], dict[str, bytes]]:
    """This table's data members, and its control files' contents."""

    control = config.zip.control
    data: dict[str, zipfile.ZipInfo] = {}
    controls: dict[str, bytes] = {}
    for info in archive.infolist():
        if info.is_dir():
            continue
        name = info.filename.rsplit("/", 1)[-1]
        if control.where == "file" and _token(control.file, name) is not None:
            if name in controls:
                raise _Refused(f"two control files named {name}")
            controls[name] = archive.read(info)
        elif _token(config.zip.members, name) is not None:
            if name.startswith((".", "_")) or name in ("", ".", ".."):
                # a file keeps its name, and the pipeline skips names that start with . or _
                raise _Refused(
                    f"{name}: a file name starting with . or _ is skipped when the pipeline reads "
                    "the folder, so it would never load; rename it in the zip"
                )
            if name in data:
                raise _Refused(f"two files named {name}")
            data[name] = info
    if not data:
        held = sorted(
            info.filename.rsplit("/", 1)[-1] for info in archive.infolist() if not info.is_dir()
        )
        raise _Refused(
            f"no file matches {config.zip.members} (matched in any case); the zip holds "
            f"{_listed(held)}"
        )
    return [data[name] for name in sorted(data)], controls


# The columns of a parquet, avro, or excel file, read from its footer or header (a Spark schema
# read). Without one those formats are left to the recon sum.
ColumnsOf = Callable[[str, str], list[str]]


def _first_line(path: Path, skip_first: bool) -> str | None:
    with open(path, "rb") as handle:
        for number, line in enumerate(handle):
            if number == 0 and skip_first:
                continue
            if line.strip():
                return line.decode("utf-8-sig", errors="replace").rstrip("\r\n")
    return None


def _sum_column_problem(
    config: PipelineConfig,
    path: Path,
    name: str,
    *,
    skip_first: bool = False,
    columns_of: ColumnsOf | None = None,
) -> str | None:
    """Why the data file at ``path`` cannot hold ``control.sum_column``, or None when it can.

    Reads one line of a line format, or the schema of a parquet or avro file: never the whole file.
    """

    column = config.zip.control.sum_column
    if not column:
        return None
    wanted = column.lower()
    fmt = config.file_format
    missing = f"recon sum column {column} is not in {name}"
    if fmt in ("csv", "delimited"):
        first = _first_line(path, skip_first)
        if first is None:
            return f"{missing}: the file is empty" if config.header else None
        fields = _fields(config, first, config.delimiter or ",")
        if config.header:
            return None if wanted in {f.strip().lower() for f in fields} else missing
        declared = [c.name.lower() for c in config.columns]
        position = declared.index(wanted) + 1 if wanted in declared else 0
        if position and len(fields) < position:
            return f"{missing}: it has {len(fields)} field(s), and {column} is field {position}"
        return None
    if fmt == "fixed_width":
        first = _first_line(path, skip_first)
        slot = next((c for c in config.fixed_columns if c.name.lower() == wanted), None)
        if first is not None and slot is not None and len(first) < slot.start:
            return (
                f"{missing}: its lines are {len(first)} long, and {column} starts at {slot.start}"
            )
        return None
    if fmt == "json" and not config.json_multiline:
        first = _first_line(path, False)
        if first is None:
            return None
        try:
            record = _json_record(first, config)
        except ValueError:
            return f"{missing}: its first line is not a JSON record"
        keys = {str(k).lower() for k in record} if isinstance(record, dict) else set()
        return None if wanted in keys else missing
    if fmt in ("parquet", "avro") and columns_of is not None:
        return None if wanted in {c.lower() for c in columns_of(str(path), fmt)} else missing
    return None


_LINE_FORMATS = frozenset({"csv", "delimited", "text", "fixed_width", "json"})
# Parquet, avro, and excel are summed by Spark. Without a reader the check is skipped, so a
# unit test of a fake file can still unpack; the job always passes one.
_COLUMNAR_FORMATS = frozenset({"parquet", "avro", "excel"})
TotalsOf = Callable[[str, str, str | None, bool], tuple[int, str | None]]


def _sum_is_text(config: PipelineConfig) -> bool:
    column = (config.zip.control.sum_column or "").lower()
    if not column:
        return False
    for declared in config.columns:
        if declared.name.lower() == column:
            return declared.type_name.lower().split("(", 1)[0] in {"string", "varchar", "char"}
    return False


def _number_field(text: str, what: str) -> Decimal:
    try:
        return Decimal(text.strip())
    except InvalidOperation:
        raise _Refused(f"{what} is not a number: {text.strip()!r}") from None


def _line_figures(config: PipelineConfig, path: Path) -> tuple[int, Decimal | None]:
    """Data rows and the sum column in a line file. The header is not a data row for csv."""

    control = config.zip.control
    column = control.sum_column
    fmt = config.file_format
    delimiter = config.delimiter if fmt != "fixed_width" else None
    if fmt in ("csv", "delimited") and delimiter is None:
        delimiter = ","
    skip_header = bool(config.header) and fmt in ("csv", "delimited")
    count = 0
    total = Decimal(0) if column else None
    header: list[str] | None = None
    with open(path, encoding="utf-8-sig", errors="replace") as handle:
        for raw in handle:
            line = raw.rstrip("\r\n")
            if not line.strip():
                continue
            if fmt == "json":
                try:
                    record = _json_record(line, config)
                except ValueError as error:
                    raise _Refused(f"{path.name} has a line that is not JSON: {error}") from None
                count += 1
                if column and total is not None:
                    if not isinstance(record, dict):
                        raise _Refused(f"{path.name} is not a JSON object")
                    found = next(
                        (
                            value
                            for key, value in record.items()
                            if str(key).lower() == column.lower()
                        ),
                        None,
                    )
                    if found is None:
                        raise _Refused(f"recon sum column {column} is not in {path.name}")
                    total += _number_field(str(found), f"{path.name} {column}")
                continue
            if skip_header and header is None:
                header = _fields(config, line, delimiter)
                continue
            count += 1
            if column is None or total is None:
                continue
            if fmt == "fixed_width":
                slot = next(
                    (c for c in config.fixed_columns if c.name.lower() == column.lower()), None
                )
                if slot is None:
                    raise _Refused(f"recon sum column {column} is not in {path.name}")
                if len(line) < slot.start:
                    raise _Refused(
                        f"recon sum column {column} starts at {slot.start}; "
                        f"a line of {path.name} is {len(line)} long"
                    )
                total += _number_field(
                    line[slot.start - 1 : slot.start - 1 + slot.length], f"{path.name} {column}"
                )
                continue
            fields = _fields(config, line, delimiter)
            if header is not None:
                names = [name.strip().lower() for name in header]
                if column.lower() not in names:
                    raise _Refused(f"recon sum column {column} is not in {path.name}")
                index = names.index(column.lower())
            else:
                declared = [c.name.lower() for c in config.columns]
                index = declared.index(column.lower()) if column.lower() in declared else -1
            if index < 0 or index >= len(fields):
                raise _Refused(f"recon sum column {column} is not in {path.name}")
            total += _number_field(fields[index], f"{path.name} {column}")
    return count, total


def _figures(
    config: PipelineConfig, path: Path, totals_of: TotalsOf | None
) -> tuple[int, Decimal | None]:
    if config.file_format in _LINE_FORMATS:
        return _line_figures(config, path)
    if config.file_format in _COLUMNAR_FORMATS and totals_of is not None:
        column = config.zip.control.sum_column
        count, total = totals_of(str(path), config.file_format, column, _sum_is_text(config))
        return count, (Decimal(total) if total is not None else None)
    return 0, None


def _sum_disagreement(recon_sum: str, total: Decimal | None, parts: str = "") -> str:
    """Why a file's sum is not the control's, or empty when they agree to ``SUM_PLACES`` decimal
    places. Both sides are rounded to the same places, whatever the control wrote: a control of
    ``30`` is not a file that sums to ``30.4``."""

    expected = _SUM_COMPARE.quantize(Decimal(recon_sum), _SUM_PLACE)
    actual = _SUM_COMPARE.quantize(total or Decimal(0), _SUM_PLACE)
    if actual != expected:
        shown = f"; the rows added up as {parts}" if parts else ""
        return (
            f"recon sum: control {expected:f}, file {actual:f} "
            f"(compared to {SUM_PLACES} decimal places){shown}"
        )
    return ""


def _disagree(member: Member, count: int, total: Decimal | None) -> str:
    """Why this file's own rows do not match its control, or empty when they do."""

    if member.recon_count is not None and member.recon_count != count:
        return f"recon count: control {member.recon_count}, file {count}"
    if member.recon_sum is not None:
        return _sum_disagreement(member.recon_sum, total)
    return ""


def _require_match(
    config: PipelineConfig, member: Member, path: Path, totals_of: TotalsOf | None
) -> None:
    """Refuse the delivery when the file's count or sum is not the control's. ``where: none`` has
    no sender figure, so there is nothing to refuse."""

    if config.zip.control.where == "none":
        return
    if config.file_format in _COLUMNAR_FORMATS and totals_of is None:
        return
    count, total = _figures(config, path, totals_of)
    problem = _disagree(member, count, total)
    if problem:
        raise _Refused(
            f"{problem} in {member.member} (control {member.recon_source})",
            source=member.recon_source,
            recon_count=member.recon_count,
            recon_sum=member.recon_sum,
            actual_count=count,
            actual_sum=str(total) if total is not None else None,
            member=member.member,
        )
    # it agrees: keep what was found, so the manifest and the ledger can show the check was made
    member.verified_count = count
    member.verified_sum = str(total) if total is not None else None


def _commit(partial: Path, target: Path) -> None:
    os.replace(partial, target)


def _control_names(config: PipelineConfig, path: Path) -> list[str]:
    """The control files inside the zip, by name. The zip is only listed; nothing is read or written.

    A zip that cannot be opened raises ``_Refused``, and its extract then fails it with the reason.
    """

    with _open(path) as archive:
        names = [
            info.filename.rsplit("/", 1)[-1] for info in archive.infolist() if not info.is_dir()
        ]
    return sorted({n for n in names if _token(config.zip.control.file, n) is not None})


class _ZipKind:
    """A delivery that is a zip: its data members are written out of it."""

    @staticmethod
    def acknowledged(config: PipelineConfig, path: Path) -> list[str]:
        """What the companion is named after: the zip (``<zip name><suffix>``), or with
        ``of: control`` each control file in it (``X.ctl`` -> ``X.ctl.OK``). It is beside the zip."""

        ack = config.zip.acknowledge
        if ack is None:
            return []
        if ack.of == "control":
            return _control_names(config, path)
        return [_original_name(path.name)]

    @staticmethod
    def take(config, path, grain, *, replace, dry_run, columns_of, totals_of) -> list[Member]:
        return _extract_zip(
            config,
            path,
            grain,
            replace=replace,
            dry_run=dry_run,
            columns_of=columns_of,
            totals_of=totals_of,
        )


class _FileKind:
    """A delivery that is one plain data file: it is moved into the raw path, or copied when an
    inline recon line has to be left out."""

    @staticmethod
    def acknowledged(config: PipelineConfig, path: Path) -> list[str]:
        return [_original_name(path.name)] if config.zip.acknowledge is not None else []

    @staticmethod
    def take(config, path, grain, *, replace, dry_run, columns_of, totals_of) -> list[Member]:
        name = _original_name(path.name)
        control = config.zip.control
        target = _member_target(config, grain, name)
        if target.exists() and not replace:
            raise _Refused(_taken_already(config, target))
        member = Member(name, str(target), control.where)
        if control.where == "inline":
            member.recon_source = f"{control.line} line"
        problem = _sum_column_problem(
            config,
            path,
            name,
            skip_first=control.where == "inline" and control.line == "first",
            columns_of=columns_of,
        )
        if problem:
            raise _Refused(problem)
        if dry_run:
            return [member]
        target.parent.mkdir(parents=True, exist_ok=True)
        try:
            if control.where != "inline":
                _require_match(config, member, path, totals_of)
                os.replace(path, target)
                return [member]
            partial = target.with_name(f".{target.name}.part")
            try:
                with open(path, "rb") as source, open(partial, "wb") as out:
                    line, header = _copy(source, out, control.line, _header_cleaner(config))
                _inline(config, member, line, header)
                _require_match(config, member, partial, totals_of)
                _commit(partial, target)
            finally:
                partial.unlink(missing_ok=True)
        except OSError as error:
            raise _Refused(f"could not write {target}: {error}", where="inbound") from None
        return [member]


def _kind(config: PipelineConfig) -> _ZipKind | _FileKind:
    return _ZipKind() if config.zip.packed else _FileKind()


def extract(
    config: PipelineConfig,
    path: Path,
    grain: str,
    *,
    replace: bool = False,
    dry_run: bool = False,
    columns_of: ColumnsOf | None = None,
    totals_of: TotalsOf | None = None,
) -> list[Member]:
    """Take this table's files from the delivery at ``path`` into ``<raw_path>/<grain>/``.

    Everything is checked before a file is left there; a failure part way removes the files this
    call wrote. ``replace`` (a reprocess) writes over files already there. ``dry_run`` checks the
    delivery and returns the files without writing them (an inline recon is not read then).
    """

    return _kind(config).take(
        config,
        path,
        grain,
        replace=replace,
        dry_run=dry_run,
        columns_of=columns_of,
        totals_of=totals_of,
    )


def _extract_zip(
    config: PipelineConfig,
    path: Path,
    grain: str,
    *,
    replace: bool,
    dry_run: bool,
    columns_of: ColumnsOf | None,
    totals_of: TotalsOf | None,
) -> list[Member]:
    control = config.zip.control
    with _open(path) as archive:
        infos, controls = _plan(config, archive)
        names = [info.filename.rsplit("/", 1)[-1] for info in infos]
        paired = _pair_controls(config, names, controls) if control.where == "file" else {}
        members: list[Member] = []
        for name in names:
            target = _member_target(config, grain, name)
            if target.exists() and not replace:
                raise _Refused(_taken_already(config, target))
            member = Member(name, str(target), control.where)
            if control.where == "file":
                source, row = paired[name]
                member.recon_source = source
                what = f"control file {source}"
                member.recon_count, member.recon_sum = _recon_values(
                    control, list(row.values()), list(row), what
                )
                _check_name(control, list(row.values()), list(row), what)
                member.business_date = _business_date(control, list(row.values()), list(row), what)
            elif control.where == "inline":
                member.recon_source = f"{control.line} line"
            members.append(member)
        if dry_run:
            return members
        # Three steps, so the pipeline never sees a delivery that is only partly there or unchecked:
        #   1. every file in the zip, the control files and any other, is read through and its
        #      checksum checked;
        #   2. every data file is written under a hidden name and checked against its control: its
        #      row count and its sum must be the control's;
        #   3. only when all of them agree are they renamed into place, one after another.
        # A failure in any step removes whatever this call wrote.
        staged: list[tuple[Path, Path]] = []
        written: list[Path] = []
        partial: Path | None = None
        try:
            bad = archive.testzip()
            if bad is not None:
                raise _Refused(f"corrupt or truncated zip: bad checksum for {bad}")
            for info, member in zip(infos, members, strict=True):
                skip = control.line if control.where == "inline" else None
                partial, line, header = _stage_member(
                    archive, info, Path(member.path), skip, _header_cleaner(config)
                )
                staged.append((partial, Path(member.path)))
                if skip:
                    _inline(config, member, line, header)
                problem = _sum_column_problem(config, partial, member.member, columns_of=columns_of)
                if problem:
                    raise _Refused(problem, member=member.member)
                _require_match(config, member, partial, totals_of)
                partial = None
            for ready, final in staged:
                _commit(ready, final)
                written.append(final)
        except (_Refused, zipfile.BadZipFile, EOFError, OSError) as error:
            if partial is not None:
                partial.unlink(missing_ok=True)
            for ready, _ in staged:
                ready.unlink(missing_ok=True)
            for done in written:
                done.unlink(missing_ok=True)
            if isinstance(error, _Refused):
                if error.members is None:
                    error.members = members  # so each file of the delivery can be recorded
                raise
            if isinstance(error, OSError):
                folder = Path(config.path.rstrip("/")) / grain
                raise _Refused(f"could not write into {folder}: {error}", where="inbound") from None
            raise _Refused(f"corrupt or truncated zip: {error}") from None
    return members


# ----------------------------------------------------------------------------------- history


def zip_history(
    spark: Any, catalog: str, pipeline_ids: list[str]
) -> dict[tuple[str, str], dict[str, Any]]:
    """For each table and zip name: whether the zip was ever extracted, and its latest status.

    Read from the archive rows (``archive:`` messages under a ``zip-`` update), hot and archived, so
    a zip name is never extracted twice. A ``held``, ``already processed``, or ``waiting`` row says
    nothing about the zip it names and is left out.
    """

    if not pipeline_ids:
        return {}
    meta = f"{require_catalog(catalog)}.framework_meta"
    listed = ", ".join(sql_string(pid) for pid in sorted(pipeline_ids))
    where = (
        f"dataflow IN ({listed}) AND error_message LIKE 'archive:%' "
        f"AND error_message NOT LIKE '{HELD}%' AND error_message NOT LIKE '{ALREADY}%' "
        f"AND error_message NOT LIKE '{WAITING}%' AND error_message NOT LIKE '{UNMATCHED}%'"
    )
    columns = "dataflow, src_file_name, status, error_message, recorded_at"
    rows = _rows(
        spark.sql(
            f"SELECT dataflow, src_file_name, status, error_message, extracted FROM ("
            f"SELECT {columns}, max(CASE WHEN error_message LIKE '{EXTRACTED}%' THEN 1 ELSE 0 END) "
            "OVER (PARTITION BY dataflow, src_file_name) AS extracted, "
            "row_number() OVER (PARTITION BY dataflow, src_file_name ORDER BY recorded_at DESC) AS n "
            f"FROM (SELECT {columns} FROM {meta}.ledger_detail WHERE {where} "
            f"UNION ALL SELECT {columns} FROM {meta}.ledger_detail_archive WHERE {where})"
            ") WHERE n = 1"
        )
    )
    return {
        (str(row["dataflow"]), str(row["src_file_name"])): {
            "status": row["status"],
            "message": row["error_message"],
            "extracted": bool(row["extracted"]),
        }
        for row in rows
    }


def _original_name(name: str) -> str:
    """A zip moved aside next to one of the same name has a timestamp suffix; this drops it."""

    return re.sub(r"\.\d{8}T\d{6,12}$", "", name)


# ------------------------------------------------------------------------------------- unpack


def unpack_zip(
    path: Path,
    tables: list[PipelineConfig],
    now: datetime,
    history: dict[tuple[str, str], dict[str, Any]],
    *,
    grain: str | None = None,
    replace: bool = False,
    inbound: Inbound | None = None,
    columns_of: ColumnsOf | None = None,
    totals_of: TotalsOf | None = None,
) -> list[Outcome]:
    """Take one delivery for every table it feeds: all of them, or none.

    Whatever becomes of it, what came with it goes the same way (see ``_unpack_zip``), and a date
    folder this leaves empty is removed, so the inbound folder is ready for the next batch.
    """

    try:
        return _unpack_zip(
            path,
            tables,
            now,
            history,
            grain=grain,
            replace=replace,
            inbound=inbound,
            columns_of=columns_of,
            totals_of=totals_of,
        )
    finally:
        _tidy(path.parent, tables[0])


def _tidy(folder: Path, config: PipelineConfig) -> None:
    """Remove a folder directly inside the inbound folder when nothing is left in it. Never the
    inbound folder itself, and never a folder that still holds anything."""

    try:
        if folder != inbound_folder(config) and folder.parent == inbound_folder(config):
            folder.rmdir()  # only an empty folder can be removed
    except OSError:
        pass


def _unpack_zip(
    path: Path,
    tables: list[PipelineConfig],
    now: datetime,
    history: dict[tuple[str, str], dict[str, Any]],
    *,
    grain: str | None = None,
    replace: bool = False,
    inbound: Inbound | None = None,
    columns_of: ColumnsOf | None = None,
    totals_of: TotalsOf | None = None,
) -> list[Outcome]:

    name = _original_name(path.name)
    stamp = grain or grain_stamp(tables[0], now)
    first = tables[0]
    acks: list[Path] = []

    def outcome(
        config: PipelineConfig, status: str, message: str, where: str, members=()
    ) -> Outcome:
        control = config.zip.control
        source = control.file if control.where == "file" else None
        return Outcome(
            config.pipeline_id,
            name,
            where,
            status,
            message,
            stamp,
            list(members),
            control.where,
            source,
        )

    if not replace:
        held = _held_by(tables, name, history)
        if held:
            return [outcome(c, "FAILED", HELD + held, str(path)) for c in tables]
        seen = [c for c in tables if history.get((c.pipeline_id, name), {}).get("extracted")]
        if seen:
            beside = _acknowledgements(path, tables, inbound)[
                1
            ]  # the acknowledgements it came with
            target = _aside(first, FAILED_FOLDER, stamp, path.name)
            _move(path, target)
            for ack in beside:
                _move(ack, _aside(first, FAILED_FOLDER, stamp, ack.name))
            _keep_controls(tables, target, stamp, FAILED_FOLDER)
            message = f"{ALREADY}{name} was extracted before; reload it with backfill"
            if beside:
                message += f". Its acknowledgement file(s) moved with it: {_listed([a.name for a in beside])}"
            return [outcome(c, "FAILED", message, str(target)) for c in tables]
        missing, acks = _acknowledgements(path, tables, inbound)
        if missing:
            arrived = datetime.fromtimestamp(path.stat().st_mtime, UTC)
            wait = min(c.zip.acknowledge.wait for c in tables if c.zip.acknowledge is not None)
            deadline = arrived + wait
            listed = ", ".join(missing)
            if now <= deadline:
                message = (
                    f"{WAITING}{listed} not arrived; the delivery fails after "
                    f"{deadline:%Y-%m-%d %H:%M} UTC"
                )
                return [outcome(c, "FAILED", message, str(path)) for c in tables]
            # Past its wait the delivery fails every run, and stays where it is: nothing is moved, so
            # the run after the acknowledgement arrives takes it like any other.
            message = (
                f"{ACK_MISSING}{listed} did not arrive within "
                f"{_wait_text(wait)} of the delivery ({arrived:%Y-%m-%d %H:%M} UTC); the delivery "
                "is left in place and fails each run until it arrives"
            )
            return [outcome(c, "FAILED", message, str(path)) for c in tables]
    if not first.zip.packed and len(tables) > 1:
        names = ", ".join(c.pipeline_id for c in tables)
        message = f"{ARCHIVE}{name} matches more than one inbound table ({names}); left in place"
        return [outcome(c, "FAILED", message, str(path)) for c in tables]
    extracted: dict[str, list[Member]] = {}
    try:
        for config in tables:
            extracted[config.pipeline_id] = extract(
                config,
                path,
                stamp,
                replace=replace,
                columns_of=columns_of,
                totals_of=totals_of,
            )
    except _Refused as refused:
        for members in extracted.values():
            for member in members:
                Path(member.path).unlink(missing_ok=True)
        if refused.where == "inbound":
            message = f"{ARCHIVE}{refused}; left in {path.parent} for the next run"
            return [outcome(c, "FAILED", message, str(path)) for c in tables]
        target = _aside(first, FAILED_FOLDER, stamp, path.name)
        _move(path, target)
        for ack in acks:
            _move(ack, _aside(first, FAILED_FOLDER, stamp, ack.name))
        _keep_controls(tables, target, stamp, FAILED_FOLDER)
        rows = []
        for config in tables:
            row = outcome(config, "FAILED", ARCHIVE + str(refused), str(target))
            if refused.source:
                row.recon_source = refused.source
            row.recon_count = refused.recon_count
            row.recon_sum = refused.recon_sum
            row.recon_actual_count = refused.actual_count
            row.recon_actual_sum = refused.actual_sum
            row.members = _refused_members(refused, str(target))
            rows.append(row)
        return rows
    in_place = path.parent == volume_root(first.path) / ARCHIVE_FOLDER / stamp
    target = path if in_place else _aside(first, ARCHIVE_FOLDER, stamp, path.name)
    manifest = {
        "zip": name,
        "grain": stamp,
        "unpacked_at": now.astimezone(UTC).isoformat(),
        "tables": {pid: [asdict(m) for m in members] for pid, members in extracted.items()},
    }
    if acks:
        manifest["acknowledged_by"] = [ack.name for ack in acks]
    saved = _save_controls(tables, path, stamp) if path.exists() else []
    if saved:
        manifest["controls"] = [control.name for control in saved]
    if target != path and path.exists():  # a plain file moved into the raw path leaves nothing
        _move(path, target)
    target.parent.mkdir(parents=True, exist_ok=True)
    for ack in acks:
        _move(ack, _aside(first, ARCHIVE_FOLDER, stamp, ack.name))
    _write_json(manifest_path(target), manifest)
    return [
        outcome(
            config,
            "PROCESSED",
            f"{EXTRACTED}{len(extracted[config.pipeline_id])} file(s) into "
            f"{Path(config.path.rstrip('/')) / stamp}"
            + _verified_text(extracted[config.pipeline_id])
            + (
                f"; control file(s) kept in {saved[0].parent}: {_listed([s.name for s in saved])}"
                if saved
                else ""
            )
            + (f"; acknowledged by {', '.join(a.name for a in acks)}" if acks else ""),
            str(target),
            extracted[config.pipeline_id],
        )
        for config in tables
    ]


def _verified_text(members: list[Member]) -> str:
    """What each file held when it was checked against its control, before it was placed."""

    checked = [m for m in members if m.verified_count is not None]
    if not checked:
        return ""
    parts = [
        f"{m.member}: {m.verified_count} rows"
        + (f", sum {m.verified_sum}" if m.verified_sum is not None else "")
        + f" = control {m.recon_source}"
        for m in checked
    ]
    return f"; verified against its control before loading: {_listed(parts, limit=3)}"


def describe_zip_files(dataflow: str, items: list[dict[str, Any]]) -> None:
    """Say, on each file's ledger row, which zip it came from and what its control said.

    Called as the pipeline writes the file rows, so a file that loaded and reconciled is a complete
    row at once and nothing is written for it afterwards. The zip is found by the date folder the
    file is in (``<volume>/_archive/<date>/``) and its manifest. A file from no zip is left as it is.
    """

    manifests: dict[Path, list[tuple[Path, dict[str, Any]]]] = {}
    for item in items:
        raw = item.get("src_file_path")
        volume = volume_root(str(raw)) if raw else None
        if volume is None:
            continue
        original = plain_path(str(raw))
        for folder in (ARCHIVE_FOLDER, LEGACY_ARCHIVE_FOLDER):
            base = volume / folder / Path(original).parent.name
            if base not in manifests:
                manifests[base] = _manifests_in(base)
            for zip_path, manifest in manifests[base]:
                members = manifest.get("tables", {}).get(dataflow, [])
                member = next((m for m in members if plain_path(m["path"]) == original), None)
                if member is None:
                    continue
                item["src_object"] = str(zip_path)
                item["recon_where"] = member.get("recon_where")
                item["recon_source"] = member.get("recon_source")
                item["recon_count"] = member.get("recon_count")
                item["recon_sum"] = member.get("recon_sum")
                # what the pipeline read, and what the file held when it was checked before it was
                # placed: the figures the control was matched against
                item["recon_actual_count"] = item.get("rows_read")
                item["recon_actual_sum"] = member.get("verified_sum")
                item["load_business_date"] = member.get("business_date")
                break
            else:
                continue
            break


def _manifests_in(folder: Path) -> list[tuple[Path, dict[str, Any]]]:
    if not folder.is_dir():
        return []
    found = []
    for entry in sorted(folder.glob("*.json")):
        zip_path = entry.with_name(entry.name[: -len(".json")])
        manifest = read_manifest(zip_path)
        if manifest is not None:
            found.append((zip_path, manifest))
    return found


def _package(zip_path: Path) -> list[Path]:
    """What came with a delivery, beside it in the archive: its manifest, the control files kept from
    it, and the acknowledgement files that released it."""

    manifest = read_manifest(zip_path)
    if manifest is None:
        return []
    names = [manifest_path(zip_path).name, *manifest.get("controls", [])]
    names += manifest.get("acknowledged_by", [])
    return [zip_path.parent / n for n in dict.fromkeys(names) if (zip_path.parent / n).is_file()]


def _move_package(
    config: PipelineConfig, zip_path: Path, folder: str, grain: str | None = None
) -> Path:
    """Move a delivery into ``<volume>/<folder>/<grain>/`` with everything that came with it: its
    control files, its acknowledgement files and its manifest. Returns the zip's new path.

    A delivery is in one place only, whole, so a reprocess finds all of it where the zip is.
    """

    grain = grain or zip_path.parent.name
    companions = _package(zip_path) or _companions_beside(
        config, zip_path
    )  # before the manifest moves
    # a copy parked beside an earlier one carries a timestamp: it goes back under its own name
    target = _aside(config, folder, grain, _original_name(zip_path.name))
    _move(zip_path, target)
    for companion in companions:
        _move(companion, _aside(config, folder, grain, _original_name(companion.name)))
    return target


def _ack_names(config: PipelineConfig, zip_path: Path) -> list[str]:
    ack = config.zip.acknowledge
    if ack is None:
        return []
    try:
        return [ack.companion(n) for n in _kind(config).acknowledged(config, zip_path)]
    except _Refused:
        return []


def _companions_beside(config: PipelineConfig, zip_path: Path) -> list[Path]:
    """The control and acknowledgement files of a delivery that has no manifest beside it, found by
    name: a delivery parked when it was refused (before it was extracted) has none. They were parked
    with it, possibly under a timestamp, and travel with it again when it is taken back. The newest of
    each name is taken."""

    folder = zip_path.parent
    wanted: list[str] = []
    try:
        if config.zip.packed and config.zip.control.where == "file":
            wanted += _control_names(config, zip_path)
        if config.zip.acknowledge is not None:
            wanted += [
                config.zip.acknowledge.companion(n)
                for n in _kind(config).acknowledged(config, zip_path)
            ]
    except _Refused:
        return []
    if not folder.is_dir():
        return []
    entries = [e for e in os.scandir(folder) if e.is_file()]
    found: list[Path] = []
    for name in dict.fromkeys(wanted):
        hits = [Path(e.path) for e in entries if _original_name(e.name).upper() == name.upper()]
        if hits:
            found.append(max(hits, key=lambda p: p.stat().st_mtime))
    return found


def park_package(config: PipelineConfig, zip_path: Path) -> Path:
    """Move a delivery that failed into ``_failed/<grain>/``, whole."""

    return _move_package(config, zip_path, FAILED_FOLDER)


def _missing_companions(zip_path: Path) -> list[str]:
    """The files recorded as having come with a delivery that are no longer beside it: its control
    files and the acknowledgement files that released it. Empty for a zip with no manifest (a corrected
    copy put in the inbound folder, or one archived before manifests listed them)."""

    manifest = read_manifest(zip_path)
    if manifest is None:
        return []
    recorded = [*manifest.get("controls", []), *manifest.get("acknowledged_by", [])]
    return [n for n in dict.fromkeys(recorded) if not (zip_path.parent / n).is_file()]


def park_delivery_of(config: PipelineConfig, data_path: str) -> Path | None:
    """The delivery a data file came from, parked whole. Used when that file is parked in ``_failed``
    (a ``fail`` rule or schema drift blocked it): its zip and control file go with it, so the failed
    folder holds the file and what it is to be checked against. None when it was not from a delivery."""

    if config.zip is None:
        return None
    original = plain_path(data_path)
    root = volume_root(config.path)
    if root is None:
        return None
    for folder in (ARCHIVE_FOLDER, LEGACY_ARCHIVE_FOLDER):
        base = root / folder / Path(original).parent.name
        if not base.is_dir():
            continue
        for found in sorted(base.glob("*.json")):
            zip_path = base / found.name[: -len(".json")]
            manifest = read_manifest(zip_path)
            members = (manifest or {}).get("tables", {}).get(config.pipeline_id, [])
            if zip_path.is_file() and any(plain_path(m["path"]) == original for m in members):
                return park_package(config, zip_path)
    return None


def _parked_copy(config: PipelineConfig, archived: str) -> Path | None:
    """Where a delivery went when it was parked in ``_failed`` after it was archived, or None."""

    root = volume_root(config.path)
    if root is None:
        return None
    name = Path(archived).name
    base = root / FAILED_FOLDER / Path(archived).parent.name
    for candidate in (base / name, *sorted(base.glob(f"{name}.*"))):
        if candidate.is_file() and read_manifest(candidate) is not None:
            return candidate
    return None


def _park_failed(config: PipelineConfig, zip_path: Path, data_paths: list[str]) -> Path:
    """A delivery that failed after it was extracted: the data files that failed go to ``_failed``
    (``block_zip``: all of them), with the zip, its control files, acknowledgements and manifest."""

    from lakeflow_framework.failed_files import move_failed

    for data_path in data_paths:
        move_failed(config.path, data_path)
    return park_package(config, zip_path)


def _keep_controls(tables: list[PipelineConfig], zip_path: Path, stamp: str, folder: str) -> None:
    """Write a failed zip's control files out beside it, so the failed folder holds what the data
    was to be checked against. A zip that cannot be read has none to write."""

    try:
        _save_controls(tables, zip_path, stamp, folder)
    except (_Refused, OSError):
        log.warning(
            "could not read the control files of %s; the zip is in %s", zip_path.name, zip_path
        )


def _save_controls(
    tables: list[PipelineConfig], path: Path, stamp: str, folder: str = ARCHIVE_FOLDER
) -> list[Path]:
    """Write each control file of a zip out beside the zip's archive, as the sender wrote it.

    The control files are read from inside the zip to verify the data, and would otherwise be seen
    nowhere. They go to ``<volume>/_archive/<grain>/`` (``_failed`` for a zip that failed), never to
    the raw path, so no table reads them.
    """

    first = tables[0]
    wanted = [c for c in tables if c.zip.packed and c.zip.control.where == "file"]
    if not wanted:
        return []
    saved: list[Path] = []
    with _open(path) as archive:
        for info in archive.infolist():
            name = info.filename.rsplit("/", 1)[-1]
            if info.is_dir() or not any(
                _token(c.zip.control.file, name) is not None for c in wanted
            ):
                continue
            target = _aside(first, folder, stamp, name)
            target.parent.mkdir(parents=True, exist_ok=True)
            partial = target.with_name(f".{target.name}.part")
            try:
                partial.write_bytes(archive.read(info))
                os.replace(partial, target)
            finally:
                partial.unlink(missing_ok=True)
            saved.append(target)
    return saved


def _acknowledgements(
    path: Path, tables: list[PipelineConfig], inbound: Inbound | None
) -> tuple[list[str], list[Path]]:
    """The acknowledgement files this delivery still lacks, and the ones already there.

    A zip that cannot be read is not waited for: its extract fails it with the reason.
    """

    folder = path.parent
    if inbound is None:
        inbound = Inbound(names={folder: _listing(folder)})
    missing: list[str] = []
    present: list[Path] = []
    for config in tables:
        ack = config.zip.acknowledge
        if ack is None:
            continue
        try:
            names = _kind(config).acknowledged(config, path)
        except _Refused:
            return [], present
        for wanted in (ack.companion(n) for n in names):
            if inbound.has(folder, wanted):
                found = inbound.path(folder, wanted)
                if found not in present:
                    present.append(found)
            elif wanted not in missing:
                missing.append(wanted)
    return missing, present


def _listing(folder: Path) -> dict[str, str]:
    if not folder.is_dir():
        return {}
    return {e.name.upper(): e.name for e in os.scandir(folder) if e.is_file()}


def _wait_text(wait: timedelta) -> str:
    return Acknowledge(wait).wait_text


def _held_by(
    tables: list[PipelineConfig], name: str, history: dict[tuple[str, str], dict[str, Any]]
) -> str:
    """The zips this one waits for: a ``hold`` table whose latest zip row is FAILED takes nothing
    but that zip."""

    waiting: list[str] = []
    for config in tables:
        if config.zip.control.next_run != "hold":
            continue
        failed = sorted(
            zip_name
            for (pid, zip_name), seen in history.items()
            if pid == config.pipeline_id and seen["status"] == "FAILED"
        )
        if failed and name not in failed:
            waiting.extend(f for f in failed if f not in waiting)
    return f"waiting for {', '.join(waiting)}" if waiting else ""


def manifest_path(archive: Path | str) -> Path:
    return Path(str(archive) + ".json")


def read_manifest(archive: Path | str) -> dict[str, Any] | None:
    path = manifest_path(archive)
    if not path.is_file():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def _write_json(path: Path, document: dict[str, Any]) -> None:
    partial = path.with_name(f".{path.name}.part")
    partial.write_text(json.dumps(document, indent=1, sort_keys=True), encoding="utf-8")
    os.replace(partial, path)


def _move(source: Path, target: Path) -> None:
    """Move a file under the name it has. A file already at the target is replaced, and a file that is
    already there stays where it is: nothing is renamed."""

    if source == target:
        return
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        target.unlink()
    shutil.move(str(source), str(target))
    log.info("moved %s to %s", source, target)


def _refused_members(refused: _Refused, archive: str) -> list[Member]:
    """Each file a refused delivery was to place, with why it was not: the one that did not match its
    control carries both figures, and the others say they were held back with it."""

    found: list[Member] = []
    for member in refused.members or []:
        if member.member == refused.member:
            found.append(
                dataclasses.replace(
                    member,
                    verified_count=refused.actual_count,
                    verified_sum=refused.actual_sum,
                    problem=f"{refused} (the whole zip was refused, in {archive})",
                )
            )
        else:
            blame = f"{refused.member} does not pass" if refused.member else "the zip was refused"
            found.append(
                dataclasses.replace(
                    member, problem=f"not placed: {blame}, so none of the zip was (in {archive})"
                )
            )
    return found


def _member_rows(
    config: PipelineConfig, outcome: Outcome, update_id: str, now: datetime
) -> list[dict[str, Any]]:
    """One ``ledger_detail`` row for each file of a refused delivery: the file's own name and path,
    the control file and what it said, and what the file held. Its message does not start with
    ``archive:``, which is how a zip's own row is told from a file's."""

    return [
        {
            **_base_row(config, update_id, now),
            "status": "FAILED",
            "src_object": outcome.path,
            "src_file_path": member.path,
            "src_file_name": member.member,
            "error_message": member.problem,
            # a refused file was never loaded: what it held is read, and all of it is not kept
            "rows_read": member.verified_count or 0,
            "rows_dropped": member.verified_count or 0,
            "recon_where": member.recon_where,
            "recon_source": member.recon_source,
            "recon_count": member.recon_count,
            "recon_sum": member.recon_sum,
            "recon_actual_count": member.verified_count,
            "recon_actual_sum": member.verified_sum,
            "load_business_date": member.business_date,
        }
        for member in outcome.members
        if outcome.status == "FAILED" and member.problem
    ]


def _unmatched_outcomes(inbound: Inbound, now: datetime) -> list[Outcome]:
    """One FAILED row per table for each file in an inbound folder that no table's glob takes."""

    rows: list[Outcome] = []
    for path, held, tables in inbound.folders:
        root = inbound_folder(tables[0])
        message = (
            f"{UNMATCHED}{path.name}/ is a folder inside {path.parent}, two levels below "
            f"{root.name}/. Deliveries are read from {root.name}/ and from the folders directly "
            f"inside it (a date folder), so its {len(held)} file(s) were not taken: "
            f"{_listed(held)}. Move them up one level"
        )
        stamp = grain_stamp(tables[0], now)
        for config in tables:
            rows.append(
                Outcome(
                    config.pipeline_id,
                    f"{path.name}/",
                    str(path),
                    "FAILED",
                    message,
                    stamp,
                    [],
                    config.zip.control.where,
                    None,
                )
            )
    for path, tables in inbound.orphans:
        message = (
            f"{UNMATCHED}{path.name} is an acknowledgement file with no delivery beside it in "
            f"{path.parent}. It was left in place, and it would release a delivery of that name "
            "that arrives later: remove it if its delivery has gone"
        )
        stamp = grain_stamp(tables[0], now)
        for config in tables:
            rows.append(
                Outcome(
                    config.pipeline_id,
                    path.name,
                    str(path),
                    "FAILED",
                    message,
                    stamp,
                    [],
                    config.zip.control.where,
                    None,
                )
            )
    for path, tables in inbound.unmatched:
        patterns = ", ".join(sorted({c.zip.glob for c in tables}))
        message = (
            f"{UNMATCHED}{path.name} is in {path.parent} but matches none of: {patterns}. "
            "It was left in place. Names are matched in any case: check its name against the glob"
        )
        stamp = grain_stamp(tables[0], now)
        for config in tables:
            outcome = Outcome(
                config.pipeline_id,
                path.name,
                str(path),
                "FAILED",
                message,
                stamp,
                [],
                config.zip.control.where,
                None,
            )
            rows.append(outcome)
    return rows


def unpack_zips(
    spark: Any,
    catalog: str,
    configs: list[PipelineConfig],
    *,
    run_id: str,
    now: datetime | None = None,
    poll_seconds: float | None = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> list[Outcome]:
    """Extract every waiting zip for these tables and record each one. Raises ZipFailure when a zip
    failed and none was taken, so the pipeline does not run for nothing; otherwise the recon task
    after the pipeline fails the job.

    A delivery whose acknowledgement has not arrived is waited for inside this task: it is checked
    again every ``poll_seconds`` until the acknowledgement arrives (the delivery is then taken like
    any other) or its ``acknowledge.wait`` runs out (it then fails, and stays in place for the next
    run). Other deliveries are taken first and do not wait for it. Polling is off when ``now`` is
    given, unless ``poll_seconds`` is too, so a fixed clock cannot wait forever."""

    if poll_seconds is None:
        poll_seconds = ACK_POLL_SECONDS if now is None else 0
    now = now or clock()
    zipped = [c for c in configs if c.zip is not None]
    inbound = scan_inbound(zipped)
    by_id = {c.pipeline_id: c for c in zipped}
    update_id = f"{ZIP_UPDATE}{run_id}"
    unmatched = _unmatched_outcomes(inbound, now)
    for o in unmatched:
        log.warning("%s %s: %s", o.pipeline_id, o.zip_name, o.message)
    # A file no glob takes is recorded as FAILED, with the globs it was checked against, so the
    # ledger says why nothing loaded. It fails the ledger row, not the job: a folder may be shared with other jobs.
    write_rows(
        spark, catalog, [_archive_row(by_id[o.pipeline_id], o, update_id, now) for o in unmatched]
    )
    if not inbound.deliveries:
        log.info("unpack: no delivery waiting")
        return []
    history = zip_history(spark, catalog, [c.pipeline_id for c in zipped])
    columns_of = spark_columns(spark)
    totals_of = spark_totals(spark)
    outcomes: list[Outcome] = []
    pending = inbound.deliveries
    while True:
        waiting: list[Path] = []
        for path, tables in pending.items():
            result = unpack_zip(
                path,
                tables,
                now,
                history,
                inbound=inbound,
                columns_of=columns_of,
                totals_of=totals_of,
            )
            if poll_seconds > 0 and result and all(o.message.startswith(WAITING) for o in result):
                log.info("%s: %s", path.name, result[0].message)
                waiting.append(path)
                continue
            outcomes.extend(result)
        if not waiting:
            break
        sleep(poll_seconds)
        now = clock()
        # List again: the acknowledgement may be there now. Once a delivery's wait has run out,
        # unpack_zip fails it (acknowledgement missing) instead of reporting it as waiting.
        inbound = scan_inbound(zipped)
        pending = {p: t for p, t in inbound.deliveries.items() if p in waiting}
        if not pending:
            break
    write_rows(
        spark,
        catalog,
        [
            *[_archive_row(by_id[o.pipeline_id], o, update_id, now) for o in outcomes],
            *[
                row
                for o in outcomes
                for row in _member_rows(by_id[o.pipeline_id], o, update_id, now)
            ],
        ],
    )
    for o in outcomes:
        if o.status == "PROCESSED":
            write_business_dates(spark, catalog, by_id[o.pipeline_id], o.members, now)
    write_ledger_rows(
        spark,
        catalog,
        [
            _ledger_row(by_id[o.pipeline_id], o, update_id, now, effective_run_as(spark))
            for o in outcomes
            if o.recon_actual_count is not None
        ],
        now,
    )
    # With polling off, a delivery still inside its wait is recorded FAILED (it is not complete) but
    # does not stop the job by itself: it may arrive on the next run. With polling on, none is left
    # here: a delivery is either taken or failed once its wait has run out.
    for o in outcomes:
        if o.message.startswith(WAITING):
            log.warning("%s %s: still waiting. %s", o.pipeline_id, o.zip_name, o.message)
    failed = [o for o in outcomes if o.status == "FAILED" and not o.message.startswith(WAITING)]
    for o in failed:
        log.error("%s %s: %s", o.pipeline_id, o.zip_name, o.message)
    if failed and all(o.status == "FAILED" for o in outcomes):
        raise ZipFailure(_summary(failed))
    return outcomes


def spark_columns(spark: Any) -> ColumnsOf:
    """Read a parquet or avro file's columns from its footer or header, not its rows."""

    return lambda path, fmt: list(spark.read.format(fmt).load(path).columns)


def spark_totals(spark: Any) -> TotalsOf:
    """Count and sum a parquet, avro, or excel file. A string sum column is cast first."""

    def read(path: str, fmt: str, column: str | None, as_string: bool) -> tuple[int, str | None]:
        frame = spark.read.format(fmt)
        if fmt == "excel":
            frame = frame.option("header", "true")
        loaded = frame.load(path)
        if not column:
            return int(loaded.count()), None
        value = f"try_cast(`{column}` AS DECIMAL(38,9))" if as_string else f"`{column}`"
        row = loaded.selectExpr("count(*) AS n", f"sum({value}) AS total").first()
        total = row["total"]
        return int(row["n"]), (None if total is None else str(total))

    return read


def _summary(failed: list[Outcome]) -> str:
    shown = "; ".join(f"{o.zip_name} ({o.pipeline_id}): {o.message}" for o in failed[:5])
    more = f"; and {len(failed) - 5} more" if len(failed) > 5 else ""
    return f"{len(failed)} zip(s) failed: {shown}{more}"


# ------------------------------------------------------------------------------------ ledger


def detail_schema() -> str:
    from lakeflow_framework.pipeline_metrics import DETAIL_SCHEMA

    return DETAIL_SCHEMA  # the recon columns are part of it


def _cell(row: dict[str, Any], column: str) -> Any:
    """A row's value for a ledger column. A business date the control did not give is the load day."""

    if column == "load_business_date":
        return row.get(column) or row.get("load_date")
    return _decimal(row.get(column)) if column in _DETAIL_SUMS else row.get(column)


def write_business_dates(
    spark: Any, catalog: str, config: PipelineConfig, members: list[Member], now: datetime
) -> None:
    """Tell the pipeline each file's business date before it reads the file. The pipeline looks it up
    by path as it stages the rows, so bronze says which business date a row is for. A file whose
    control gave none is not written: its rows take the load day."""

    rows = [
        (config.pipeline_id, plain_path(m.path), date.fromisoformat(m.business_date), now)
        for m in members
        if m.business_date
    ]
    if not rows:
        return
    meta = f"{require_catalog(catalog)}.framework_meta"
    spark.createDataFrame(
        rows, "dataflow STRING, path STRING, business_date DATE, recorded_at TIMESTAMP"
    ).write.mode("append").saveAsTable(f"{meta}.business_dates")


def write_rows(spark: Any, catalog: str, rows: list[dict[str, Any]]) -> None:
    """Append these rows to ``ledger_detail``: the hook's columns and the recon columns."""

    if not rows:
        return
    from lakeflow_framework.pipeline_metrics import DETAIL_COLUMNS

    columns = DETAIL_COLUMNS
    records = [tuple(detail_value(c, _cell(row, c)) for c in columns) for row in rows]
    meta = f"{require_catalog(catalog)}.framework_meta"
    spark.createDataFrame(records, detail_schema()).write.mode("append").saveAsTable(
        f"{meta}.ledger_detail"
    )


_STAGE = "_lff_ledger_stage"
# What a failure after the load changes in a row. Nothing else of it is touched.
_FAILURE_COLUMNS = (
    "recorded_at",
    "status",
    "src_object",
    "rows_read",
    "rows_inserted",
    "rows_quarantined",
    "rows_dropped",
    "error_message",
    "recon_where",
    "recon_source",
    "recon_count",
    "recon_sum",
    "recon_actual_count",
    "recon_actual_sum",
    "sum_breakdown",
    "load_business_date",
)


def _records(rows: list[dict[str, Any]], extra: tuple[str, ...] = ()) -> list[tuple]:
    from lakeflow_framework.pipeline_metrics import DETAIL_COLUMNS

    columns = (*DETAIL_COLUMNS, *extra)
    return [tuple(detail_value(c, _cell(row, c)) for c in columns) for row in rows]


def update_failed_files(spark: Any, catalog: str, rows: list[dict[str, Any]]) -> None:
    """Mark the files that failed after the load. The pipeline wrote each file's row as PROCESSED;
    that row is updated in place to FAILED, with the recon details. A file the pipeline never read has
    no row, so it gets one. A file that loaded and reconciled is not written to at all."""

    if not rows:
        return
    meta = f"{require_catalog(catalog)}.framework_meta"
    spark.createDataFrame(_records(rows), detail_schema()).createOrReplaceTempView(_STAGE)
    assignments = ", ".join(f"{c} = s.{c}" for c in _FAILURE_COLUMNS)
    spark.sql(
        f"MERGE INTO {meta}.ledger_detail AS t USING {_STAGE} AS s "
        "ON t.dataflow = s.dataflow AND t.update_id = s.update_id "
        "AND regexp_replace(t.src_file_path, '^dbfs:', '') "
        "= regexp_replace(s.src_file_path, '^dbfs:', '') "
        f"WHEN MATCHED THEN UPDATE SET {assignments} WHEN NOT MATCHED THEN INSERT *"
    )


_DETAIL_ONLY = (
    "load_business_date",
    "src_object",
    "recon_where",
    "recon_source",
    "recon_count",
    "recon_sum",
    "recon_actual_count",
    "recon_actual_sum",
)


def complete_files(spark: Any, catalog: str, rows: list[dict[str, Any]]) -> None:
    """Fill which zip a file came from, and what its control said, on a row already written for the
    same update. Nothing else of the row changes, and a file with no row is not given one."""

    if not rows:
        return
    meta = f"{require_catalog(catalog)}.framework_meta"
    spark.createDataFrame(_records(rows), detail_schema()).createOrReplaceTempView(_STAGE)
    assignments = ", ".join(f"{c} = s.{c}" for c in _DETAIL_ONLY)
    spark.sql(
        f"MERGE INTO {meta}.ledger_detail AS t USING {_STAGE} AS s "
        "ON t.dataflow = s.dataflow AND t.update_id = s.update_id "
        "AND regexp_replace(t.src_file_path, '^dbfs:', '') "
        "= regexp_replace(s.src_file_path, '^dbfs:', '') "
        f"WHEN MATCHED THEN UPDATE SET {assignments}"
    )


def update_failed_zip(spark: Any, catalog: str, row: dict[str, Any], was_at: str) -> None:
    """Mark a zip that failed after the load. Unpack wrote its row; that row (found by where the zip
    was) is updated to FAILED with the details, and the zip's new path."""

    from lakeflow_framework.pipeline_metrics import DETAIL_COLUMNS

    meta = f"{require_catalog(catalog)}.framework_meta"
    records = [(*_records([row])[0], was_at)]
    spark.createDataFrame(records, f"{detail_schema()}, was_at STRING").createOrReplaceTempView(
        _STAGE
    )
    assignments = ", ".join(f"{c} = s.{c}" for c in (*_FAILURE_COLUMNS, "src_file_path"))
    columns = DETAIL_COLUMNS
    spark.sql(
        f"MERGE INTO {meta}.ledger_detail AS t USING {_STAGE} AS s "
        "ON t.dataflow = s.dataflow AND t.src_file_path = s.was_at "
        f"AND t.error_message LIKE '{ARCHIVE}%' "
        f"WHEN MATCHED THEN UPDATE SET {assignments} "
        f"WHEN NOT MATCHED THEN INSERT ({', '.join(columns)}) "
        f"VALUES ({', '.join('s.' + c for c in columns)})"
    )


def _failed_message(unpack_message: str, summary_message: str) -> str:
    """The zip's message once it has failed after the load: what unpack said (so it still reads as
    extracted), and why it failed. Applied again, it gives the same message."""

    kept = unpack_message.split("; failed after the load: ")[0]
    return f"{kept}; failed after the load: {summary_message.removeprefix(ARCHIVE)}"


def _ledger_row(
    config: PipelineConfig, outcome: Outcome, update_id: str, now: datetime, run_as: str = ""
) -> dict[str, Any]:
    """One ``load_ledger`` row for a delivery refused before anything was written."""

    files = _member_rows(config, outcome, update_id, now)
    total = _parent_figures(files) if files else {}
    read = total.get("rows_read", outcome.recon_actual_count or 0)
    return {
        "layer": "bronze",
        "job_name": config.job_name or f"{config.source_system}_{config.delivery or 'adhoc'}",
        "started_at": now,
        "update_id": update_id,
        "dataflow": config.pipeline_id,
        "load_kind": "regular",
        "target_status": "FAILED",
        "ended_at": now,
        "target_table": config.table_name("bronze"),
        "source_kind": config.source_kind or "volume_files",
        "run_as": config.run_as or run_as,
        "job_run_id": update_id.removeprefix(ZIP_UPDATE),
        "rows_read": read,
        "rows_inserted": 0,
        "rows_dropped": read,
        "files_read": len(files) or 1,
        "files_failed": len(files) or 1,
        "failure_reason": outcome.message,
    }


def write_ledger_rows(spark: Any, catalog: str, rows: list[dict[str, Any]], now: datetime) -> None:
    """Append refused deliveries to ``load_ledger``. No new column."""

    if not rows:
        return
    from lakeflow_framework.load_metrics import LEDGER
    from lakeflow_framework.pipeline_metrics import LEDGER_SCHEMA, ledger_records

    meta = f"{require_catalog(catalog)}.framework_meta"
    spark.createDataFrame(ledger_records(rows, now), LEDGER_SCHEMA).write.mode(
        "append"
    ).saveAsTable(f"{meta}.{LEDGER}")


def _decimal(value: Any) -> Decimal | None:
    if value is None:
        return None
    return Decimal(str(value)).quantize(_SUM_SCALE)


def _base_row(config: PipelineConfig, update_id: str, now: datetime) -> dict[str, Any]:
    return {
        "update_id": update_id,
        "dataflow": config.pipeline_id,
        "recorded_at": now,
        "detail_kind": "file",
        "load_date": now.astimezone(UTC).date(),
        "job_name": config.job_name or f"{config.source_system}_{config.delivery or 'adhoc'}",
        "layer": "bronze",
        "load_kind": "regular",
        "target_table": config.table_name("bronze"),
        "rows_read": 0,
        "rows_inserted": 0,
        "rows_quarantined": 0,
        "rows_dropped": 0,
    }


def _archive_row(
    config: PipelineConfig, outcome: Outcome, update_id: str, now: datetime
) -> dict[str, Any]:
    """The zip's own row. For a refused delivery it is the parent of its files' rows: their counts
    and recon figures added up. Otherwise nothing was loaded, and it counts nothing."""

    row = {
        **_base_row(config, update_id, now),
        "status": outcome.status,
        "src_object": outcome.path,
        "src_file_path": outcome.path,
        "src_file_name": outcome.zip_name,
        "error_message": outcome.message,
        "rows_read": outcome.recon_actual_count or 0,
        "rows_dropped": (outcome.recon_actual_count or 0) if outcome.status == "FAILED" else 0,
        "recon_where": outcome.recon_where,
        "recon_source": outcome.recon_source,
        "recon_count": outcome.recon_count,
        "recon_sum": outcome.recon_sum,
        "recon_actual_count": outcome.recon_actual_count,
        "recon_actual_sum": outcome.recon_actual_sum,
    }
    files = _member_rows(config, outcome, update_id, now)
    if files:
        row.update(_parent_figures(files))
    elif outcome.status == "PROCESSED":
        row.update(_verified_figures(outcome.members))
    return _as_parent(row)


_PARENT_COUNTS = (
    "rows_read",
    "rows_inserted",
    "rows_quarantined",
    "rows_dropped",
    "sum_breakdown",
)


def _as_parent(row: dict[str, Any]) -> dict[str, Any]:
    """A zip's own row, for ``ledger_detail``: it counts no rows, so there is no figure to disagree
    with its files' rows. What it adds up is the recon: the controls' figures and the files'."""

    return {**row, **dict.fromkeys(_PARENT_COUNTS)}


def _verified_figures(members: list[Member]) -> dict[str, Any]:
    """What unpack checked for a zip, added up over its files: the controls' count and sum, and the
    rows and sum the files held. On the zip's own row they say the load was checked, with no row
    written for it afterwards."""

    checked = [m for m in members if m.verified_count is not None]
    if not checked:
        return {}
    wanted = [m for m in checked if m.recon_count is not None]
    sums = [m for m in checked if m.recon_sum is not None and m.verified_sum is not None]
    dates = [m.business_date for m in members if m.business_date]
    return {
        "load_business_date": max(dates) if dates else None,
        "recon_count": sum(m.recon_count for m in wanted) if wanted else None,
        "recon_actual_count": sum(m.verified_count for m in checked),
        "recon_sum": sum((Decimal(m.recon_sum) for m in sums), Decimal(0)) if sums else None,
        "recon_actual_sum": (
            sum((Decimal(m.verified_sum) for m in sums), Decimal(0)) if sums else None
        ),
    }


# -------------------------------------------------------------------------------------- recon


def _both_forms(paths: list[str]) -> list[str]:
    return [form for path in paths for form in (path, f"dbfs:{path}")]


def _chunks(values: list[str]) -> list[list[str]]:
    return [values[start : start + _IN_LIST] for start in range(0, len(values), _IN_LIST)]


def _loaded_rows(
    spark: Any, catalog: str, pipeline_id: str, paths: list[str]
) -> dict[str, dict[str, Any]]:
    """The pipeline's latest ledger row for each file (not a zip or backfill row)."""

    meta = f"{require_catalog(catalog)}.framework_meta"
    found: dict[str, dict[str, Any]] = {}
    for chunk in _chunks(_both_forms(paths)):
        rows = _rows(
            spark.sql(
                f"SELECT * FROM {meta}.ledger_detail WHERE dataflow = {sql_string(pipeline_id)} "
                f"AND src_file_path IN ({', '.join(sql_string(p) for p in chunk)}) "
                f"AND update_id NOT LIKE '{ZIP_UPDATE}%' AND update_id NOT LIKE 'backfill-%' "
                "QUALIFY row_number() OVER (PARTITION BY src_file_path ORDER BY recorded_at DESC) = 1"
            )
        )
        for row in rows:
            found[plain_path(str(row["src_file_path"]))] = row
    return found


def _sums(
    spark: Any, config: PipelineConfig, paths: list[str], since: datetime
) -> dict[str, Decimal]:
    """The control's sum column over each file's rows, bronze and quarantine together."""

    from lakeflow_framework.config import INGEST_TIMESTAMP

    column = config.zip.control.sum_column
    tables = [config.table_name("bronze")]
    if config.has_quarantine:
        tables.append(config.table_name("quarantine"))
    bound = since.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    totals: dict[str, Decimal] = {}
    for chunk in _chunks(_both_forms(paths)):
        listed = ", ".join(sql_string(p) for p in chunk)
        union = " UNION ALL ".join(
            f"SELECT {SRC_FILE_PATH} AS path, try_cast(`{column}` AS DECIMAL(38,9)) AS value "
            f"FROM {table} "
            f"WHERE {SRC_FILE_PATH} IN ({listed}) AND {INGEST_TIMESTAMP} >= TIMESTAMP '{bound}+00:00'"
            for table in tables
        )
        for row in _rows(
            spark.sql(f"SELECT path, sum(value) AS total FROM ({union}) GROUP BY path")
        ):
            key = plain_path(str(row["path"]))
            totals[key] = totals.get(key, Decimal(0)) + Decimal(str(row["total"] or 0))
    return totals


def _sum_parts(
    spark: Any, config: PipelineConfig, paths: list[str], since: datetime
) -> dict[str, dict[str, Any]]:
    """What each file's rows add up to in the control's sum column, by where they are: loaded (bronze)
    and quarantined. Dropped rows are kept nowhere, so a file with some shows less here than it held.
    Also how many values were not numbers. Empty when nothing can be added up."""

    from lakeflow_framework.config import INGEST_TIMESTAMP

    column = config.zip.control.sum_column
    tables = [("loaded", config.table_name("bronze"))]
    if config.has_quarantine:
        tables.append(("quarantined", config.table_name("quarantine")))
    bound = since.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    value = f"try_cast(`{column}` AS DECIMAL(38,9))"
    bad = f"count_if(`{column}` IS NOT NULL AND trim(CAST(`{column}` AS STRING)) <> '' AND {value} IS NULL)"
    found: dict[str, dict[str, Any]] = {}
    for kind, table in tables:
        for chunk in _chunks(_both_forms(paths)):
            listed = ", ".join(sql_string(p) for p in chunk)
            for row in _rows(
                spark.sql(
                    f"SELECT {SRC_FILE_PATH} AS path, sum({value}) AS amount, {bad} AS unparsed "
                    f"FROM {table} WHERE {SRC_FILE_PATH} IN ({listed}) "
                    f"AND {INGEST_TIMESTAMP} >= TIMESTAMP '{bound}+00:00' GROUP BY {SRC_FILE_PATH}"
                )
            ):
                entry = found.setdefault(
                    plain_path(str(row["path"])),
                    {
                        "loaded": Decimal(0),
                        "quarantined": Decimal(0),
                        "dropped": Decimal(0),
                        "unparsable": 0,
                    },
                )
                entry[kind] += Decimal(str(row["amount"] or 0))
                entry["unparsable"] += int(row["unparsed"] or 0)
    return found


def complete_breakdown(spark: Any, catalog: str, rows: list[dict[str, Any]]) -> None:
    """Fill ``sum_breakdown`` on rows already written for the same update. Nothing else of a row
    changes, and a file with no row is not given one."""

    if not rows:
        return
    meta = f"{require_catalog(catalog)}.framework_meta"
    spark.createDataFrame(_records(rows), detail_schema()).createOrReplaceTempView(_STAGE)
    spark.sql(
        f"MERGE INTO {meta}.ledger_detail AS t USING {_STAGE} AS s "
        "ON t.dataflow = s.dataflow AND t.update_id = s.update_id "
        "AND regexp_replace(t.src_file_path, '^dbfs:', '') "
        "= regexp_replace(s.src_file_path, '^dbfs:', '') "
        "WHEN MATCHED THEN UPDATE SET sum_breakdown = s.sum_breakdown"
    )


def _stored_counts(
    spark: Any, config: PipelineConfig, paths: list[str], since: datetime
) -> dict[str, int]:
    """How many rows are physically in bronze and quarantine for each file, counted in the tables
    and not taken from the pipeline's report. Empty when nothing can be counted."""

    from lakeflow_framework.config import INGEST_TIMESTAMP

    tables = [config.table_name("bronze")]
    if config.has_quarantine:
        tables.append(config.table_name("quarantine"))
    bound = since.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    stored: dict[str, int] = {}
    for chunk in _chunks(_both_forms(paths)):
        listed = ", ".join(sql_string(p) for p in chunk)
        union = " UNION ALL ".join(
            f"SELECT {SRC_FILE_PATH} AS path FROM {table} "
            f"WHERE {SRC_FILE_PATH} IN ({listed}) AND {INGEST_TIMESTAMP} >= TIMESTAMP '{bound}+00:00'"
            for table in tables
        )
        for row in _rows(spark.sql(f"SELECT path, count(*) AS n FROM ({union}) GROUP BY path")):
            key = plain_path(str(row["path"]))
            stored[key] = stored.get(key, 0) + int(row["n"] or 0)
    return stored


def _completeness(member: Member, row: dict[str, Any], stored: dict[str, int], path: str) -> str:
    """Why the load of this file is not complete, or empty when it is.

    Every row of the file is either stored (bronze or quarantine, counted in the tables) or dropped by
    a rule (the pipeline's count, exact when a table has such a rule). Together they must be the rows
    the sender's control says the file holds, or, when it gives none, the rows the pipeline read.
    """

    if not stored:
        return ""  # the tables could not be counted at all, which says nothing about this file
    read = int(row.get("rows_read") or 0)
    expected = member.recon_count if member.recon_count is not None else read
    found, dropped = stored.get(path, 0), int(row.get("rows_dropped") or 0)
    if found + dropped == expected:
        return ""
    return (
        f"incomplete load: {member.recon_source or 'the pipeline'} says {expected} row(s) for "
        f"{member.member}, but {found} are stored in bronze and quarantine and {dropped} were dropped "
        f"({found + dropped} in all; the pipeline read {read}, and reported "
        f"{int(row.get('rows_inserted') or 0)} inserted, {int(row.get('rows_quarantined') or 0)} "
        "quarantined)"
    )


def _breakdown(row: dict[str, Any] | None) -> dict[str, Any] | None:
    """A ledger row's ``sum_breakdown`` as a dict, or None when it has none (written before it was)."""

    value = (row or {}).get("sum_breakdown")
    if value is None:
        return None
    return value.asDict() if hasattr(value, "asDict") else dict(value)


def _row_total(row: dict[str, Any] | None) -> tuple[Decimal | None, str]:
    """What a file's rows added up to: loaded, quarantined and dropped together, which is the figure
    the control's sum covers. None for a row that did not record them (written before they were)."""

    if row is None:
        return None, ""
    parts = _breakdown(row)
    if parts is None:
        return None, ""
    loaded, quarantined, dropped = (
        Decimal(str(parts.get(key) or 0)) for key in ("loaded", "quarantined", "dropped")
    )
    parts = f"loaded {loaded:f} + quarantined {quarantined:f} + dropped {dropped:f}"
    return loaded + quarantined + dropped, parts


def _compare(
    member: Member, loaded: dict[str, Any] | None, total: Decimal | None, parts: str = ""
) -> str:
    """Why this file does not reconcile, or empty when it does."""

    if loaded is None:
        return NOT_LOADED + member.path
    read = int(loaded.get("rows_read") or 0)
    if member.recon_count is not None and member.recon_count != read:
        return f"recon count: control {member.recon_count}, file {read}"
    if member.recon_sum is not None:
        return _sum_disagreement(member.recon_sum, total, parts)
    return ""


def reconcile(
    spark: Any,
    catalog: str,
    config: PipelineConfig,
    archive: str,
    manifest: dict[str, Any],
    *,
    update_id: str,
    since: datetime,
    now: datetime,
    loaded_rows: Callable[[list[str]], dict[str, dict[str, Any]]] | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Ledger rows for one zip's files for one table, and the zip's summary row.

    A file's row keeps the pipeline's update id, so in ``v_ledger_detail`` it takes the place of
    the hook's row and carries its counts and recon together. A file the pipeline never read gets
    a row under the zip update. With ``block_zip`` a zip with any failed file has every file's rows
    taken out of bronze and quarantine.
    """

    members = [Member(**m) for m in manifest["tables"].get(config.pipeline_id, [])]
    paths = [m.path for m in members]
    loaded = (loaded_rows or (lambda p: _loaded_rows(spark, catalog, config.pipeline_id, p)))(paths)
    # The sum of a file is what the load recorded: its loaded, quarantined and dropped rows together.
    # A row written before it was recorded is added up from the tables instead.
    totals: dict[str, Decimal] = {}
    parts_of: dict[str, str] = {}
    parts_found: dict[str, dict[str, Any]] = {}  # what the tables say, where the load recorded none
    if config.zip.control.sum is not None and loaded:
        for path, row in loaded.items():
            total, parts = _row_total(row)
            if total:  # a recorded zero may be "not recorded" (an older pipeline): the tables say
                totals[path], parts_of[path] = total, parts
        older = [p for p in paths if p in loaded and p not in totals]
        if older:
            totals.update(_sums(spark, config, older, since))
            parts_found = _sum_parts(spark, config, older, since)
    stored = _stored_counts(spark, config, paths, since) if loaded else {}
    rows: list[dict[str, Any]] = []
    problems: dict[str, str] = {}
    pipeline_updates: list[str] = []  # the update(s) that loaded these files
    for member in members:
        row = loaded.get(member.path)
        if row is not None and row.get("update_id"):
            pipeline_updates.append(str(row["update_id"]))
        problem = ""
        # a file the pipeline blocked fails for the rule that blocked it, not for the figures
        if row is not None and row.get("status") == "FAILED":
            problem = str(row.get("error_message") or "failed in the pipeline")
        unparsable = int(
            (parts_found.get(member.path) or _breakdown(row) or {}).get("unparsable") or 0
        )
        if not problem and member.recon_sum is not None and unparsable:
            problem = (
                f"recon sum: {unparsable} value(s) in {config.zip.control.sum_column} of "
                f"{member.member} are not numbers, so the sum cannot be checked "
                f"(control {member.recon_sum} from {member.recon_source})"
            )
        if not problem:
            problem = _compare(member, row, totals.get(member.path), parts_of.get(member.path, ""))
        if not problem and row is not None:
            problem = _completeness(member, row, stored, member.path)
        if problem:
            problems[member.path] = problem
        actual_count = int(row.get("rows_read") or 0) if row is not None else None
        recon = {
            "recon_where": member.recon_where,
            "recon_source": member.recon_source,
            "recon_count": member.recon_count if member.recon_count is not None else actual_count,
            "recon_sum": member.recon_sum,
            "recon_actual_count": actual_count,
            "recon_actual_sum": totals.get(member.path) if member.recon_sum is not None else None,
            "load_business_date": member.business_date,
        }
        if row is None:
            rows.append(
                {
                    **_base_row(config, update_id, now),
                    "status": "FAILED",
                    "src_file_path": member.path,
                    "src_file_name": Path(member.path).name,
                    "src_object": archive,
                    "error_message": problem,
                    **recon,
                }
            )
            continue
        rows.append(
            {
                **{c: row.get(c) for c in row},
                **(
                    {"sum_breakdown": parts_found[member.path]}
                    if member.path in parts_found
                    else {}
                ),
                "recorded_at": now,
                "src_object": archive,  # the zip it came from
                "status": "FAILED" if problem else row.get("status"),
                "error_message": problem or row.get("error_message"),
                **recon,
            }
        )
    # A file that does not reconcile does not stay loaded: its rows are taken out of bronze and
    # quarantine, whatever on_fail says. With block_zip every file of the zip goes with it.
    blocked = config.zip.on_fail == "block_zip" and problems
    failing = set(problems) | {plain_path(p) for p in problems}
    taken = paths if blocked else [p for p in paths if p in problems]
    if taken:
        _take_out(spark, config, taken)
        first = next(iter(problems.values()))
        for row in rows:
            ours = (
                row["src_file_path"] in failing or plain_path(str(row["src_file_path"])) in failing
            )
            if not (blocked or ours):
                continue  # continue: a file that reconciled stays loaded
            if not ours:
                row["error_message"] = f"zip blocked: another file failed ({first})"
            row["status"] = "FAILED"
            row["rows_dropped"] = int(row.get("rows_read") or 0)
            row["rows_inserted"] = 0
            row["rows_quarantined"] = 0
            # taken out of the tables: all of its amount is now dropped
            before = _breakdown(row) or {}
            row["sum_breakdown"] = {
                "loaded": Decimal(0),
                "quarantined": Decimal(0),
                "dropped": sum(
                    (
                        Decimal(str(before.get(k) or 0))
                        for k in ("loaded", "quarantined", "dropped")
                    ),
                    Decimal(0),
                ),
                "unparsable": before.get("unparsable") or 0,
            }
    matched = len(members) - len(problems)
    warned = any(r.get("status") == "WARNING" for r in rows)
    status = "FAILED" if problems else ("WARNING" if warned else "PROCESSED")
    message = f"{ARCHIVE}{matched} of {len(members)} file(s) loaded and reconciled"
    if problems:
        message += f"; {len(problems)} did not: {next(iter(problems.values()))}"
        if blocked:
            message += "; every file of the zip taken out of bronze and quarantine"
        else:
            message += (
                "; the rows of the file(s) that did not were taken out of bronze and quarantine"
            )
    # The zip's row is the parent: its counts are its files' added up, and it carries the id of the
    # pipeline update that loaded them, so the two can be joined. With no file loaded there is no
    # pipeline update, and it keeps the zip task's own id.
    parent_update = sorted(set(pipeline_updates))[-1] if pipeline_updates else update_id
    summary = {
        **_base_row(config, parent_update, now),
        **_parent_figures(rows),
        "status": status,
        "src_object": archive,
        "src_file_path": archive,
        "src_file_name": manifest["zip"],
        "error_message": message,
        "recon_where": config.zip.control.where,
        "recon_source": config.zip.control.file,
    }
    # a file that reconciled has its breakdown filled where the load recorded none; one that failed is
    # written in full by the caller
    complete_breakdown(
        spark,
        catalog,
        [
            r
            for r in rows
            if r.get("status") != "FAILED"
            and plain_path(str(r.get("src_file_path"))) in parts_found
        ],
    )
    return rows, summary


def _parent_figures(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """A zip's counts and recon figures: those of its files' rows, added up. A figure none of them
    has stays empty. Count a zip's row or its files' rows, never both."""

    figures: dict[str, Any] = {
        key: sum(int(r.get(key) or 0) for r in rows)
        for key in ("rows_read", "rows_inserted", "rows_quarantined", "rows_dropped")
    }
    for key in ("recon_count", "recon_actual_count"):
        found = [int(r[key]) for r in rows if r.get(key) is not None]
        figures[key] = sum(found) if found else None
    for key in ("recon_sum", "recon_actual_sum"):
        found = [Decimal(str(r[key])) for r in rows if r.get(key) is not None]
        figures[key] = sum(found, Decimal(0)) if found else None
    dates = [str(r["load_business_date"]) for r in rows if r.get("load_business_date")]
    figures["load_business_date"] = max(dates) if dates else None
    return figures


def _take_out(spark: Any, config: PipelineConfig, paths: list[str]) -> None:
    tables = [config.table_name("bronze")]
    if config.has_quarantine:
        tables.append(config.table_name("quarantine"))
    for chunk in _chunks(_both_forms(paths)):
        listed = ", ".join(sql_string(p) for p in chunk)
        for table in tables:
            spark.sql(f"DELETE FROM {table} WHERE {SRC_FILE_PATH} IN ({listed})")


def _this_run(spark: Any, catalog: str, run_id: str) -> list[dict[str, Any]]:
    meta = f"{require_catalog(catalog)}.framework_meta"
    return _rows(
        spark.sql(
            f"SELECT dataflow, src_file_path, src_file_name, status, error_message, recorded_at "
            f"FROM {meta}.ledger_detail WHERE update_id = {sql_string(ZIP_UPDATE + run_id)} "
            "AND error_message LIKE 'archive:%'"
        )
    )


def reconcile_zips(
    spark: Any,
    catalog: str,
    configs: list[PipelineConfig],
    *,
    run_id: str,
    now: datetime | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> list[dict[str, Any]]:
    """Reconcile every zip this run extracted, record it, and raise ZipFailure on any failure
    (including a zip the unpack task already failed)."""

    by_id = {c.pipeline_id: c for c in configs if c.zip is not None}
    archives = [r for r in _this_run(spark, catalog, run_id) if r["dataflow"] in by_id]
    extracted = [r for r in archives if str(r["error_message"]).startswith(EXTRACTED)]
    taken = {id(r) for r in extracted}  # these are reconciled again below, and say if they fail
    failures = [
        f"{r['src_file_name']}: {r['error_message']}"
        for r in archives
        if r["status"] == "FAILED" and id(r) not in taken
    ]
    if extracted:
        _settle(spark, catalog, by_id, extracted, sleep)
    now = now or datetime.now(UTC)
    written: list[dict[str, Any]] = []
    extracted_updates: dict[str, set[str]] = {}
    for row in extracted:
        config = by_id[row["dataflow"]]
        manifest = read_manifest(row["src_file_path"])
        # the load may already have parked the delivery in _failed (a data file was blocked by a fail
        # rule), so the manifest is read from where it was parked, and the reason stays the real one
        parked_already = _parked_copy(config, row["src_file_path"]) if manifest is None else None
        if parked_already is not None:
            manifest = read_manifest(parked_already)
        if manifest is None:
            failures.append(f"{row['src_file_name']}: its manifest is missing")
            continue
        since = datetime.fromisoformat(manifest["unpacked_at"]) - LOAD_TIME_SLACK
        rows, summary = reconcile(
            spark,
            catalog,
            config,
            row["src_file_path"],
            manifest,
            update_id=f"{ZIP_UPDATE}{run_id}",
            since=since,
            now=now,
        )
        extracted_updates.setdefault(config.pipeline_id, set()).update(
            str(r["update_id"])
            for r in rows
            if not str(r.get("update_id", "")).startswith(ZIP_UPDATE)
        )
        if summary["status"] == "FAILED":
            failures.append(f"{manifest['zip']}: {summary['error_message']}")
            archive = str(row["src_file_path"])
            # a failed delivery leaves nowhere but _failed: its data files that failed (all of them
            # with block_zip), and the zip with its control files, acknowledgements and manifest
            data = [
                str(r["src_file_path"])
                for r in rows
                if r.get("status") == "FAILED" and str(r.get("src_file_path")) != archive
            ]
            try:
                parked = (
                    str(parked_already)
                    if parked_already is not None
                    else str(_park_failed(config, Path(archive), data))
                )
            except OSError:
                log.exception("%s failed, but could not be moved to _failed", manifest["zip"])
            else:
                summary.update(src_object=parked, src_file_path=parked)
                for r in rows:
                    if r.get("src_object") == archive:
                        r["src_object"] = parked
            # only what failed is written: those files' rows, and the zip's row, updated in place
            summary["error_message"] = _failed_message(
                str(row["error_message"]), summary["error_message"]
            )
            written.extend(r for r in rows if r.get("status") == "FAILED")
            written.append(summary)
            update_failed_files(spark, catalog, [r for r in rows if r.get("status") == "FAILED"])
            update_failed_zip(spark, catalog, _as_parent(summary), archive)
            update_failed_run(spark, catalog, [r for r in rows if r.get("status") == "FAILED"])
    _stamp_job_run(spark, catalog, run_id, extracted_updates)
    if failures:
        raise ZipFailure(f"{len(failures)} zip(s) failed: " + "; ".join(failures[:5]))
    return written


def update_failed_run(spark: Any, catalog: str, failed: list[dict[str, Any]]) -> None:
    """The pipeline reported its update COMPLETED, and the recon then failed files it had loaded and
    took them out of the tables. Say so on that update's ``load_ledger`` row (found by its update id),
    so the run and its files agree: the update is FAILED, those files are counted failed, and the
    rows taken out are no longer counted as loaded or quarantined but as dropped. A row already
    FAILED (a file blocked by a fail rule) is left as it is."""

    meta = f"{require_catalog(catalog)}.framework_meta"
    groups: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for row in failed:
        update = str(row.get("update_id") or "")
        if update and not update.startswith((ZIP_UPDATE, "backfill-")):
            groups.setdefault((str(row["dataflow"]), update), []).append(row)
    for (dataflow, update), rows in sorted(groups.items()):
        removed = sum(int(r.get("rows_read") or 0) for r in rows)
        reason = (
            f"{len(rows)} file(s) failed after the load and were taken out of the tables: "
            + "; ".join(
                f"{r.get('src_file_name')} ({str(r.get('error_message') or '').removeprefix(ARCHIVE)})"
                for r in rows[:3]
            )
        )
        kept_loaded = f"greatest(rows_inserted - {removed}, 0)"
        kept_quarantined = f"greatest(rows_quarantined - greatest({removed} - rows_inserted, 0), 0)"
        spark.sql(
            f"UPDATE {meta}.load_ledger SET target_status = 'FAILED', files_failed = {len(rows)}, "
            f"failure_reason = {sql_string(reason)}, "
            f"rows_dropped = rows_dropped + (rows_inserted - {kept_loaded}) "
            f"+ (rows_quarantined - {kept_quarantined}), "
            f"rows_inserted = {kept_loaded}, rows_quarantined = {kept_quarantined} "
            f"WHERE dataflow = {sql_string(dataflow)} AND update_id = {sql_string(update)} "
            "AND target_status <> 'FAILED'"
        )


def _stamp_job_run(spark: Any, catalog: str, run_id: str, updates: dict[str, set[str]]) -> None:
    """Put this job run's id on the pipeline's own ``load_ledger`` row for each update that loaded a
    zip's files. The pipeline cannot know which job run started it, and this task knows both; only a
    row whose ``job_run_id`` is empty is touched, and nothing else of it changes."""

    meta = f"{require_catalog(catalog)}.framework_meta"
    for dataflow, update_ids in sorted(updates.items()):
        if not update_ids:
            continue
        listed = ", ".join(sql_string(u) for u in sorted(update_ids))
        spark.sql(
            f"UPDATE {meta}.load_ledger SET job_run_id = {sql_string(run_id)} "
            f"WHERE dataflow = {sql_string(dataflow)} AND update_id IN ({listed}) "
            "AND (job_run_id IS NULL OR job_run_id = '')"
        )


# ----------------------------------------------------------------------------------- backfill


@dataclass
class Reprocess:
    """A zip a backfill extracts again into the grain it was first processed in."""

    path: Path
    name: str
    grain: str
    members: list[Member]
    stale: list[str] = field(default_factory=list)  # files of the earlier extraction it lacks now


def is_zip_item(item: str) -> bool:
    return item.lower().endswith(".zip")


def is_delivery_item(config: PipelineConfig, item: str) -> bool:
    """Whether a backfill item names a delivery to take again rather than a file to reload."""

    if config.zip is None:
        return False
    if config.zip.packed:
        return is_zip_item(item)
    if item.startswith("/") and plain_path(item).startswith(plain_path(config.path.rstrip("/"))):
        return False
    return _match(_original_name(Path(item).name), config.zip.glob)


def find_archive(config: PipelineConfig, item: str) -> tuple[Path, str | None]:
    """Where the zip a backfill names is, and the grain it was processed in (None: not yet).

    A corrected copy put back in the zip folder is taken first, then the newest copy in
    ``_failed``, then the one in ``_archive``. A full path is taken as given.
    """

    root = volume_root(config.path)
    if item.startswith("/"):
        path = Path(plain_path(item))
        if not path.is_file():
            raise ValueError(f"{item} is not there")
        grain = (
            path.parent.name
            if path.parent.parent.name in (FAILED_FOLDER, ARCHIVE_FOLDER, LEGACY_ARCHIVE_FOLDER)
            else None
        )
        return path, grain
    name = _original_name(item)
    folder = inbound_folder(config)
    inbound = _waiting_copy(folder, name)
    earlier = _copies(root, name)
    grain = earlier[0].parent.name if earlier else None
    if inbound is not None:
        return inbound, grain
    if not earlier:
        raise ValueError(
            f"{name} is not in {folder} (or a folder directly inside it), {FAILED_FOLDER}, "
            f"or {ARCHIVE_FOLDER}"
        )
    return earlier[0], grain


def _waiting_copy(folder: Path, name: str) -> Path | None:
    """A delivery of this name waiting in the inbound folder, or in a folder directly inside it
    (the newest, when several)."""

    if not folder.is_dir():
        return None
    direct = folder / name
    if direct.is_file():
        return direct
    inside = [
        Path(sub.path) / name
        for sub in os.scandir(folder)
        if sub.is_dir()
        and not sub.name.startswith((".", "_"))
        and (Path(sub.path) / name).is_file()
    ]
    return max(inside, key=lambda p: p.stat().st_mtime, default=None)


def _copies(root: Path, name: str) -> list[Path]:
    """Every copy of a zip in ``_failed`` (newest first), then in ``_archive``."""

    found: list[Path] = []
    for folder in (FAILED_FOLDER, ARCHIVE_FOLDER, LEGACY_ARCHIVE_FOLDER):
        base = root / folder
        if not base.is_dir():
            continue
        copies = [
            Path(entry.path)
            for grain in os.scandir(base)
            if grain.is_dir()
            for entry in os.scandir(grain.path)
            if entry.is_file() and _original_name(entry.name) == name
        ]
        found.extend(sorted(copies, key=lambda p: p.stat().st_mtime, reverse=True))
    return found


def _earlier_members(root: Path, name: str, pipeline_id: str) -> list[str]:
    for copy in _copies(root, name):
        manifest = read_manifest(copy)
        if manifest:
            return [m["path"] for m in manifest["tables"].get(pipeline_id, [])]
    return []


def prepare_backfill(
    spark: Any,
    catalog: str,
    config: PipelineConfig,
    mode: str,
    files: tuple[str, ...],
    *,
    run_id: str,
    dry_run: bool = False,
    now: datetime | None = None,
) -> tuple[tuple[str, ...], list[Reprocess]]:
    """Extract again the zips a backfill names, and give back what to reload instead: each zip's
    files by full path, in their first grain. The reload deletes those files' earlier rows first.

    ``mode`` failed with no files takes every zip whose latest row is FAILED. A zip that still
    cannot be taken is recorded FAILED, moved to ``_failed``, and stops the backfill.
    """

    now = now or datetime.now(UTC)
    items = [item for item in files if is_delivery_item(config, item)]
    if mode == "failed" and not files:
        history = zip_history(spark, catalog, [config.pipeline_id])
        items = sorted(
            name
            for (pid, name), seen in history.items()
            if pid == config.pipeline_id
            and seen["status"] == "FAILED"
            # a zip still waiting for its acknowledgement is not a reload: the regular run takes it
            # when the file arrives, and a backfill must not release it without
            and not str(seen["message"]).startswith(ACK_MISSING)
        )
    if not items:
        return files, []
    root = volume_root(config.path)
    plans: list[Reprocess] = []
    for item in items:
        path, grain = find_archive(config, item)
        grain = grain or grain_stamp(config, now)
        name = _original_name(path.name)
        absent = _missing_companions(path)
        if absent:
            # nothing has changed yet: say what is missing, and leave the delivery as it is
            raise ZipFailure(
                f"{name} cannot be reprocessed: files that came with it are missing from "
                f"{path.parent}: {_listed(absent)}. Put them back beside the zip, or give a corrected "
                f"zip in {inbound_folder(config)}"
            )
        try:
            members = extract(
                config,
                path,
                grain,
                replace=True,
                dry_run=dry_run,
                columns_of=spark_columns(spark),
                totals_of=spark_totals(spark),
            )
        except _Refused as refused:
            if not dry_run:
                failed = _refuse_reprocess(
                    spark, catalog, config, path, name, grain, refused, run_id, now
                )
                raise ZipFailure(f"{name}: {refused}; recorded and moved to {failed}") from None
            raise ZipFailure(f"{name}: {refused}") from None
        kept = {m.path for m in members}
        stale = [p for p in _earlier_members(root, name, config.pipeline_id) if p not in kept]
        if not dry_run:
            _drop_parked(config, [*kept, *stale])
        if not dry_run:
            write_business_dates(spark, catalog, config, members, now)
        plans.append(Reprocess(path, name, grain, members, stale))
    if not dry_run:
        rows = [
            {
                **_archive_row(
                    config,
                    Outcome(
                        config.pipeline_id,
                        plan.name,
                        str(plan.path),
                        "PROCESSED",
                        f"{EXTRACTED}{len(plan.members)} file(s) again into "
                        f"{Path(config.path.rstrip('/')) / plan.grain}",
                        plan.grain,
                        plan.members,
                        config.zip.control.where,
                        config.zip.control.file,
                    ),
                    f"{ZIP_UPDATE}{run_id}",
                    now,
                ),
                "load_kind": "backfill",
            }
            for plan in plans
        ]
        write_rows(spark, catalog, rows)
    reloaded = [item for item in files if not is_delivery_item(config, item)]
    reloaded += [m.path for plan in plans for m in plan.members]
    return tuple(dict.fromkeys(reloaded)), plans


def _drop_parked(config: PipelineConfig, paths: list[str]) -> None:
    """An earlier copy of a file, parked in ``_failed`` or ``_backfilled``, is superseded by the
    zip's: the backfill would otherwise move it back over the file just extracted."""

    from lakeflow_framework.failed_files import PARKING_FOLDERS, parked_path

    for path in paths:
        for folder in PARKING_FOLDERS:
            parked = parked_path(config.path, path, folder)
            if parked is not None:
                parked.unlink(missing_ok=True)


def _refuse_reprocess(spark, catalog, config, path, name, grain, refused, run_id, now) -> Path:
    target = path
    if path.parent != volume_root(config.path) / FAILED_FOLDER / grain:
        target = _aside(config, FAILED_FOLDER, grain, path.name)
        _move(path, target)
    outcome = Outcome(
        config.pipeline_id,
        name,
        str(target),
        "FAILED",
        ARCHIVE + str(refused),
        grain,
        [],
        config.zip.control.where,
        refused.source or config.zip.control.file,
    )
    write_rows(spark, catalog, [_archive_row(config, outcome, f"{ZIP_UPDATE}{run_id}", now)])
    return target


def finish_backfill(
    spark: Any,
    catalog: str,
    config: PipelineConfig,
    plans: list[Reprocess],
    loaded: list[dict[str, Any]],
    *,
    update_id: str,
    since: datetime,
    now: datetime | None = None,
) -> list[str]:
    """After the reload: each zip's recon, its row, and where it sits now (``_archive`` when it
    reconciled, ``_failed`` when not). Returns the zips that failed."""

    now = now or datetime.now(UTC)
    root = volume_root(config.path)
    by_path = {plain_path(str(row["src_file_path"])): row for row in loaded}
    written: list[dict[str, Any]] = []
    failed: list[str] = []
    for plan in plans:
        if plan.stale:
            _take_out(spark, config, plan.stale)
            for stale in plan.stale:
                Path(stale).unlink(missing_ok=True)
        folder = ARCHIVE_FOLDER
        earlier = read_manifest(plan.path) or {}  # what came with it; read before it is moved
        if not earlier:
            # parked when refused, so no manifest: what was parked with it is found by name
            beside = _companions_beside(config, plan.path)
            wanted_acks = {n.upper() for n in _ack_names(config, plan.path)}
            controls = [
                _original_name(p.name)
                for p in beside
                if _original_name(p.name).upper() not in wanted_acks
            ]
            acks = [
                _original_name(p.name)
                for p in beside
                if _original_name(p.name).upper() in wanted_acks
            ]
            if controls:
                earlier["controls"] = controls
            if acks:
                earlier["acknowledged_by"] = acks
        manifest = {
            "zip": plan.name,
            "grain": plan.grain,
            "unpacked_at": since.astimezone(UTC).isoformat(),
            "tables": {config.pipeline_id: [asdict(m) for m in plan.members]},
        }
        for key in ("controls", "acknowledged_by"):
            if earlier.get(key):
                manifest[key] = earlier[key]
        rows, summary = reconcile(
            spark,
            catalog,
            config,
            str(plan.path),
            manifest,
            update_id=update_id,
            since=since,
            now=now,
            loaded_rows=lambda paths: {p: by_path[p] for p in paths if p in by_path},
        )
        if summary["status"] == "FAILED":
            folder = FAILED_FOLDER
            failed.append(f"{plan.name}: {summary['error_message']}")
        target = plan.path
        if plan.path.parent != root / folder / plan.grain:
            # the zip and what came with it move together, in either direction
            target = _move_package(config, plan.path, folder, plan.grain)
        if folder == ARCHIVE_FOLDER:
            if "controls" not in manifest:
                # a corrected zip came with no record: keep its control files beside it now
                saved = _save_controls([config], target, plan.grain)
                if saved:
                    manifest["controls"] = [s.name for s in saved]
            _write_json(manifest_path(target), manifest)
        summary.update(src_object=str(target), src_file_path=str(target), load_kind="backfill")
        for row in rows:
            row["load_kind"] = "backfill"
            row["src_object"] = str(target)
        # the backfill wrote each file's row as it loaded it, before the zip's manifest was settled,
        # so a file that loaded and reconciled gets which zip and what its control said now. Only those
        # columns are filled; its status and counts stay as written
        complete_files(spark, catalog, [r for r in rows if r.get("status") != "FAILED"])
        # the zip's row was written when it was taken again; only a failure changes it, or files taken
        # out because the corrected zip no longer holds them
        if summary["status"] == "FAILED" or plan.stale:
            message = f"{EXTRACTED}{len(plan.members)} file(s) again into "
            message += f"{Path(config.path.rstrip('/')) / plan.grain}"
            if summary["status"] == "FAILED":
                message = _failed_message(message, summary["error_message"])
            if plan.stale:
                message += f"; {len(plan.stale)} earlier file(s) no longer in the zip taken out"
            summary["error_message"] = message
            written.extend(r for r in rows if r.get("status") == "FAILED")
            written.append(summary)
            update_failed_files(spark, catalog, [r for r in rows if r.get("status") == "FAILED"])
            update_failed_zip(spark, catalog, _as_parent(summary), str(plan.path))
    return failed


def _settle(
    spark: Any,
    catalog: str,
    by_id: dict[str, PipelineConfig],
    extracted: list[dict[str, Any]],
    sleep: Callable[[float], None],
) -> None:
    """Wait for the hook's rows for this run's files, and catch up an update the hook missed."""

    wanted: dict[str, list[str]] = {}
    for row in extracted:
        manifest = read_manifest(row["src_file_path"]) or {"tables": {}}
        wanted.setdefault(row["dataflow"], []).extend(
            m["path"] for m in manifest["tables"].get(row["dataflow"], [])
        )
    for attempt in range(SETTLE_TRIES):
        missing = {
            pid: paths
            for pid, paths in wanted.items()
            if len(_loaded_rows(spark, catalog, pid, paths)) < len(paths)
        }
        if not missing:
            return
        if attempt == SETTLE_TRIES - 2:
            from lakeflow_framework.load_catchup import catch_up_loads

            catch_up_loads(spark, catalog, pipeline_ids=sorted(missing), keep_kind=True)
        if attempt < SETTLE_TRIES - 1:
            sleep(SETTLE_SECONDS)
