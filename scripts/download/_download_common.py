# Shared download-and-stage helper
# ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
# Author: Sharique Mohammad
# Date: November 2026
#
# Purpose: size-checked streamed download (several files at once), one retry rule
# for every request, staging into chunked files that continue after a stop, delete
# of the downloaded file, and the release record. A stage writes to
# data/staging/_incomplete and its files move to data/staging/<source> when it is
# complete.

import csv
import gc
import json
import re
import shutil
import sys
import threading
import time
from collections import deque
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import closing, contextmanager, suppress
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from functools import cache
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ingestion"))

from _chunk_writer import (
    ChunkedCSVWriter,
    ChunkedJSONLWriter,
    compact_parquet,
    needs_compaction,
)
from _genomic_formats import read_table
from _memory_guard import PeakRSSMonitor

from config import DATA_RAW_DIR, DATA_STAGING_DIR, LOGS_DIR, get_logger

logger = get_logger(__name__)

MAX_FILE_BYTES = 15 * 1024**3
REQUEST_TIMEOUT = 60
STREAM_CHUNK_BYTES = 1024 * 1024
PROGRESS_SECONDS = 5
RETRIES = 5
RETRY_WAIT_SECONDS = 10
RATE_WAIT_SECONDS = 60
UNPACK_BLOCK_BYTES = 16 * 1024 * 1024
MIN_FREE_BYTES = 5 * 1024**3
STAGE_CAP_BYTES = 1024**3
WORKERS = 8  # downloads at the same time
RETRY_STATUS = frozenset({429, 500, 502, 503, 504})
INCOMPLETE = "_incomplete"  # folder of data/staging for unfinished stages
MANIFEST = "_manifest"  # folder of data/staging: the files a stage published
RESUME_DAYS = 3  # an older unfinished stage starts again
DISK_CHECK_BYTES = 256 * 1024**2  # for a download of unknown size
SAVE_SECONDS = 5  # between two saves of the progress of a copy stage
REPLACE_TRIES = 20  # another program can hold a file open for a moment
REPLACE_WAIT_SECONDS = 0.5

RELEASE_RECORD = LOGS_DIR / "acquisition" / "release_record.csv"
RECORD_FIELDS = [
    "source",
    "datasets",
    "tag",
    "file",
    "url",
    "last_modified",
    "bytes",
    "rows_read",
    "rows_kept",
    "recorded_at",
]

# A url with this prefix is a page saved by hand to data/raw/<source>/<file name>.
MANUAL = "manual:"

# (tag, url, file name); the tag goes into the discriminator column, if any.
FileSpec = tuple[str, str, str]
# parse(path, tag) yields ({dataset: batch}, rows read).
Parser = Callable[[Path, str], Iterator[tuple[dict[str, pd.DataFrame], int]]]
# fetch(url, destination, timeout) -> {"bytes", "last_modified"}, or None to skip.
Fetch = Callable[[str, Path, float], dict | None]


class DiskFull(RuntimeError):
    pass


class Stopped(RuntimeError):
    """A download that another part of the stage made unnecessary."""


_stop = threading.Event()
_space = threading.Lock()
_reserved = 0  # bytes that running downloads will still write
_local = threading.local()


def _session() -> requests.Session:
    """One connection pool per thread, so a file does not open a new connection."""
    if not hasattr(_local, "session"):
        _local.session = requests.Session()
    return _local.session


@contextmanager
def _reserve(folder: Path, size: int):
    """Hold `size` bytes of disk for one download; DiskFull when they are not free."""
    global _reserved
    with _space:
        if disk_short(folder, _reserved + size):
            raise DiskFull(
                f"under {MIN_FREE_BYTES / 1024**3:.0f} GB of disk would stay free "
                f"after {size / 1024**2:.0f} MB more"
            )
        _reserved += size
    try:
        yield
    finally:
        with _space:
            _reserved -= size


def _retry_wait(response, attempt: int) -> int:
    after = getattr(response, "headers", {}).get("Retry-After", "")
    if after.isdigit():
        return int(after)
    base = RATE_WAIT_SECONDS if response.status_code == 429 else RETRY_WAIT_SECONDS
    return base * attempt


def _pause(reason: str, attempt: int, wait: int | None = None) -> None:
    """Log one retry and wait for it."""
    wait = RETRY_WAIT_SECONDS * attempt if wait is None else wait
    logger.warning(f"{reason}; retry {attempt} of {RETRIES} in {wait} s")
    time.sleep(wait)


def disk_short(folder: Path, more: int = 0) -> bool:
    """True when `more` bytes on the disk of `folder` leave under MIN_FREE_BYTES."""
    return shutil.disk_usage(folder).free - more < MIN_FREE_BYTES


def get_url(url: str, **options):
    """`requests.get` that asks again after a broken connection, a 429 or a server
    error. The caller checks the status of the answer."""
    for attempt in range(1, RETRIES + 2):
        try:
            response = requests.get(url, **options)
        except (requests.ConnectionError, requests.Timeout) as error:
            if attempt > RETRIES:
                raise
            _pause(type(error).__name__, attempt)
            continue
        status = getattr(response, "status_code", 200)
        if status not in RETRY_STATUS or attempt > RETRIES:
            return response
        _pause(f"HTTP {status}", attempt, _retry_wait(response, attempt))
    return response


def _resumable(dest: Path, response: requests.Response) -> bool:
    """True when the server sent the rest of a file that did not change."""
    if response.status_code != 206:
        return False
    stamp = response.headers.get("Last-Modified")
    return not stamp or parsedate_to_datetime(stamp).timestamp() <= dest.stat().st_mtime


def _write(response: requests.Response, dest: Path, have: int, total: int) -> int:
    written = have
    last_log = time.monotonic()
    check_at = have + DISK_CHECK_BYTES
    with open(dest, "ab" if have else "wb") as f:
        for chunk in response.iter_content(chunk_size=STREAM_CHUNK_BYTES):
            if _stop.is_set():
                raise Stopped(dest.name)
            f.write(chunk)
            written += len(chunk)
            if written > MAX_FILE_BYTES:
                break
            if not total and written >= check_at:
                check_at += DISK_CHECK_BYTES
                if disk_short(dest.parent):
                    raise DiskFull(
                        f"under {MIN_FREE_BYTES / 1024**3:.0f} GB of disk is free"
                    )
            if time.monotonic() - last_log > PROGRESS_SECONDS:
                pct = written / total * 100 if total else 0
                logger.info(
                    f"{dest.name}: {written / 1024**2:.0f} of {total / 1024**2:.0f} MB ({pct:.0f}%)"
                )
                last_log = time.monotonic()
    return written


def download(url: str, dest: Path, timeout: float = REQUEST_TIMEOUT) -> dict | None:
    """Stream `url` to `dest`; after a broken connection, continue from the
    bytes on disk; after a 429 or a server error, wait (Retry-After) and try
    again. None when the file is over MAX_FILE_BYTES; DiskFull when the file does
    not fit on the disk."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    for attempt in range(1, RETRIES + 2):
        have = dest.stat().st_size if dest.exists() else 0
        # identity: fda.gov labels a zip as gzip-encoded unless it is asked for
        # an unencoded file.
        headers = {"Accept-Encoding": "identity"}
        if have:
            headers["Range"] = f"bytes={have}-"
        try:
            with _session().get(
                url, stream=True, timeout=timeout, headers=headers
            ) as response:
                if response.status_code in RETRY_STATUS and attempt <= RETRIES:
                    wait = _retry_wait(response, attempt)
                    _pause(f"{dest.name}: HTTP {response.status_code}", attempt, wait)
                    continue
                if have and response.status_code == 416:
                    size = response.headers.get("Content-Range", "").rpartition("/")[2]
                    if size.isdigit() and int(size) != have:
                        logger.warning(
                            f"{dest.name}: {have} bytes on disk, {size} at the server; "
                            "downloading it again"
                        )
                        dest.unlink()
                        continue
                    logger.info(f"{dest.name}: already complete on disk")
                    return {
                        "bytes": have,
                        "last_modified": response.headers.get("Last-Modified", ""),
                    }
                response.raise_for_status()
                # A compressed transfer: Content-Length is not the file size,
                # and a byte range of it cannot be appended.
                encoded = bool(response.headers.get("Content-Encoding"))
                if have and encoded:
                    dest.unlink()
                    continue
                if have and not _resumable(dest, response):
                    if response.status_code == 206:
                        # The rest of a changed file is not the whole file.
                        dest.unlink()
                        continue
                    have = 0
                length = (
                    0 if encoded else int(response.headers.get("Content-Length", 0))
                )
                total = have + length if length else 0
                if total > MAX_FILE_BYTES:
                    dest.unlink(missing_ok=True)
                    logger.warning(
                        f"Skipped, {total / 1024**3:.1f} GB is over 15 GB: {url}"
                    )
                    return None
                action = "Resuming" if have else "Downloading"
                logger.info(
                    f"{action} {dest.name} at {have / 1024**2:.0f} of {total / 1024**2:.0f} MB"
                )
                with _reserve(dest.parent, max(0, total - have)):
                    written = _write(response, dest, have, total)
                last_modified = response.headers.get("Last-Modified", "")
        except (
            requests.ConnectionError,
            requests.Timeout,
            requests.exceptions.ChunkedEncodingError,
        ) as error:
            if attempt > RETRIES:
                raise
            broke = f"connection broke ({type(error).__name__})"
            _pause(f"{dest.name}: {broke}, from the bytes on disk", attempt)
            continue

        if written > MAX_FILE_BYTES:
            dest.unlink(missing_ok=True)
            logger.warning(f"Stopped, over 15 GB without a size header: {url}")
            return None
        if total and written > total:
            dest.unlink(missing_ok=True)
            raise RuntimeError(f"{dest.name}: expected {total} bytes, got {written}")
        if total and written < total:
            if attempt > RETRIES:
                raise RuntimeError(
                    f"{dest.name}: {written} of {total} bytes after retries"
                )
            _pause(f"{dest.name}: ended early", attempt)
            continue
        return {"bytes": written, "last_modified": last_modified}
    raise RuntimeError(f"{dest.name}: download failed")


def _record_rows(source: str | None = None, datasets: str | None = None) -> list:
    """The rows of the release record, or those of one stage."""
    if not RELEASE_RECORD.exists():
        return []
    with open(RELEASE_RECORD, newline="", encoding="utf-8") as f:
        return [
            row
            for row in csv.DictReader(f)
            if source is None
            or (row["source"] == source and row["datasets"] == datasets)
        ]


def recorded() -> set[tuple[str, str]]:
    return {(row["source"], row["datasets"]) for row in _record_rows()}


def recorded_tags(source: str, datasets: str) -> set[str]:
    """The file tags recorded for one stage."""
    return {row["tag"] for row in _record_rows(source, datasets)}


def record(rows: list[dict]) -> None:
    new = not RELEASE_RECORD.exists()
    RELEASE_RECORD.parent.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(tz=UTC).isoformat(timespec="seconds")
    with open(RELEASE_RECORD, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=RECORD_FIELDS)
        if new:
            writer.writeheader()
        for row in rows:
            writer.writerow({**row, "recorded_at": stamp})


def staged_bytes(writer: ChunkedCSVWriter | ChunkedJSONLWriter) -> int:
    return sum(path.stat().st_size for path in writer.chunk_paths)


def read_json(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def replace_file(source: Path, target: Path) -> None:
    """`source.replace(target)`; try again while Windows refuses it because a
    virus scanner or the search index holds one of the files."""
    for attempt in range(1, REPLACE_TRIES + 1):
        try:
            source.replace(target)
        except PermissionError:
            if attempt == REPLACE_TRIES:
                raise
            time.sleep(REPLACE_WAIT_SECONDS)
        else:
            return


def write_atomic(path: Path, data: bytes) -> None:
    """Write through a temporary file, so a broken write never looks complete."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_bytes(data)
    replace_file(temporary, path)


def write_json(path: Path, value: dict) -> None:
    write_atomic(path, json.dumps(value).encode())


def _published(folder: Path, source: str, dataset: str) -> list[Path]:
    """The staged files of one dataset in `folder`."""
    stem = f"{source}_{dataset}"
    patterns = (
        f"{stem}_chunk_*.*",
        f"{stem}_part_*.parquet",
        f"{stem}__*.parquet",
        f"{stem}.parquet",
    )
    return [path for pattern in patterns for path in folder.glob(pattern)]


def _finish_compaction(folder: Path, scratch: Path) -> None:
    ready = scratch / "ready.json"
    plan = read_json(ready)
    if not plan:
        shutil.rmtree(scratch / "parts", ignore_errors=True)
        return
    # An output can have the name of an input: move first, so that a repeat
    # after a stop deletes no output.
    for made, name in plan["outputs"].items():
        if (scratch / "parts" / made).exists():
            replace_file(scratch / "parts" / made, folder / name)
    for name in set(plan["inputs"]) - set(plan["outputs"].values()):
        (folder / name).unlink(missing_ok=True)
    ready.unlink()


def split_and_combine(folder: Path, source: str, dataset: str, scratch: Path) -> None:
    """Split the large Parquet files of a copied dataset and combine the small ones
    of one part, to the chunk size. The rows do not change. A stop in the middle is
    finished by the next call."""
    stem = f"{source}_{dataset}"
    pattern = rf"^{re.escape(stem)}(?:_part_(?P<tag>.+?))?(?:__\d+)?\.parquet$"
    _finish_compaction(folder, scratch)
    groups: dict[str | None, list[Path]] = {}
    for path in sorted(folder.glob(f"{stem}*.parquet")):
        found = re.match(pattern, path.name)
        if found:
            groups.setdefault(found.group("tag"), []).append(path)
    for tag, files in groups.items():
        if not needs_compaction(files):
            continue
        size = sum(f.stat().st_size for f in files)
        if disk_short(folder, size):
            logger.warning(f"{stem}: files left as they are, too little free disk")
            return
        parts = compact_parquet(files, scratch / "parts")
        base = f"{stem}_part_{tag}" if tag else stem
        outputs = {
            part.name: f"{base}__{number:04d}.parquet"
            for number, part in enumerate(parts, start=1)
        }
        if not tag and len(parts) == 1:
            outputs = {parts[0].name: f"{stem}.parquet"}
        write_json(
            scratch / "ready.json",
            {"inputs": [f.name for f in files], "outputs": outputs},
        )
        _finish_compaction(folder, scratch)
        logger.info(f"{base}: {len(files)} file(s) -> {len(parts)} part(s)")


def _parquet_rows(paths: list[Path]) -> int:
    return sum(pq.ParquetFile(path).metadata.num_rows for path in paths)


def _write_counts(
    folder: Path, source: str, dataset: str, rows: int, moving_window: bool = False
) -> None:
    """`<source>_<dataset>.rows.json`: the staged files of a dataset and their
    rows. The Bronze load compares what it reads with it."""
    names = sorted(path.name for path in _published(folder, source, dataset))
    target = folder / f"{source}_{dataset}.rows.json"
    content = {"files": names, "rows": rows}
    if moving_window:
        content["moving_window"] = True
    write_json(target, content)


def _recorded_rows(source: str, datasets: str) -> int | None:
    """The rows of one stage in the release record, the last entry per file."""
    rows = _record_rows(source, datasets)
    kept = {row["file"]: int(row["rows_kept"]) for row in rows}
    return sum(kept.values()) if kept else None


def _remove_empty_work(work: Path) -> None:
    """Remove the work folder of a stage and its parents when they hold nothing."""
    for folder in (work / "parts", work, work.parent, work.parent.parent):
        with suppress(OSError):  # not empty, or already gone
            folder.rmdir()


def tidy_copied(source: str, dataset: str) -> None:
    """`split_and_combine` for a copy stage that is already staged, and its
    count file. A dataset without one gets it only when the staged rows are those
    of the release record."""
    folder = DATA_STAGING_DIR / source
    if not folder.is_dir():
        return
    scratch = DATA_STAGING_DIR / INCOMPLETE / source / dataset
    split_and_combine(folder, source, dataset, scratch)
    _remove_empty_work(scratch)
    files = _published(folder, source, dataset)
    if not files:
        return
    counted = read_json(folder / f"{source}_{dataset}.rows.json")
    rows = counted.get("rows", _recorded_rows(source, dataset))
    if rows == _parquet_rows(files):
        _write_counts(folder, source, dataset, rows)


class _Prefetch:
    """Downloads the next files of a stage while the current one is staged. At most
    WORKERS files wait, so data/raw stays small."""

    def __init__(self, jobs: list[tuple[str, Path]], timeout: float):
        self.timeout = timeout
        self.queue = deque(jobs)
        self.waiting: dict[Path, Future] = {}
        self.pool = ThreadPoolExecutor(WORKERS) if len(jobs) > 1 else None

    def get(self, url: str, dest: Path, timeout: float) -> dict | None:
        while self.pool and self.queue and len(self.waiting) < WORKERS:
            next_url, next_dest = self.queue.popleft()
            if next_dest not in self.waiting:
                self.waiting[next_dest] = self.pool.submit(
                    download, next_url, next_dest, self.timeout
                )
        future = self.waiting.pop(dest, None)
        if future is None:
            return download(url, dest, timeout)
        try:
            return future.result()
        except DiskFull:
            logger.warning("little free disk: one download at a time from here")
            self.close()
            return download(url, dest, timeout)

    def close(self, delete: bool = False) -> None:
        """Stop the running downloads; `delete` removes what they fetched."""
        waiting = list(self.waiting)
        if self.pool:
            _stop.set()
            self.pool.shutdown(wait=True, cancel_futures=True)
            _stop.clear()
            self.pool = None
        if delete:
            for dest in waiting:
                dest.unlink(missing_ok=True)
        self.queue.clear()
        self.waiting.clear()


def stage(
    source: str,
    datasets: list[str],
    files: list[FileSpec],
    parse: Parser,
    capped: tuple[str, ...] = (),
    keep_manual: bool = False,
    pause_seconds: float = 0,
    force: bool = False,
    timeout_seconds: float = REQUEST_TIMEOUT,
    compress: bool = False,
    jsonl: bool = False,
    fetch: Fetch | None = None,
    copy: bool = False,
    keep_file: bool = False,
    new_only: bool = False,
    signature: str = "",
    moving_window: bool = False,
) -> bool:
    """Download each file, stage its batches, delete it; record when all are done.
    Returns False when the stage was not staged (a manual file is missing, a file
    was skipped, the disk is full, or no dataset got a row). The files are written
    to data/staging/_incomplete and replace the old staged files only when the
    stage is complete. A stage that stopped continues after its last finished file,
    while `signature` and the files before it are the same. A parser with
    `needs_all_files` reads every file again and keeps the downloads until the end.

    Plain downloads without a pause run WORKERS at a time; the files are staged in
    list order.

    With `copy` a Parquet file is moved as it is, and at the end large files are
    split and small ones of one tag are combined: `<source>_<dataset>_part_<tag>__
    <number>.parquet` (`<source>_<dataset>.parquet` or `..__<number>.parquet` for
    an empty tag). The stage has one dataset and `parse` is not used.

    With `new_only` only the files with a new tag are fetched and added, when the
    earlier files are still in the staging folder; else everything is staged again.

    When a dataset in `capped` reaches STAGE_CAP_BYTES, the parse and the
    remaining files stop; list a capped dataset last in `datasets` and in the
    parse order, so no other dataset is cut. `keep_manual` keeps a file saved
    by hand; `pause_seconds` waits between downloads (rate-limited APIs);
    `force` stages even when the stage is recorded (the caller decided);
    `timeout_seconds` is the request timeout (a server that builds its answer
    first needs more); `compress` writes `.csv.gz` chunks; `jsonl` writes JSON
    lines (a parser then yields lists of mappings); `fetch` replaces `download`
    for urls that are not plain files (BigQuery); `keep_file` keeps a fetched file
    that cannot be fetched again the same day; `moving_window` marks a source
    that gives only its latest time span: its file names carry the staging time,
    so the Bronze load keeps the older files."""
    key = "+".join(datasets)
    if not force and (source, key) in recorded():
        logger.info(f"{source}/{key}: already staged, skipping")
        return True
    if copy and len(datasets) != 1:
        raise ValueError(f"{source}: a copy stage has one dataset")

    out_dir = DATA_STAGING_DIR / source
    work = DATA_STAGING_DIR / INCOMPLETE / source / datasets[0]
    made = work / "files"
    journal = work / "progress.json"
    manifest = DATA_STAGING_DIR / MANIFEST / source / f"{datasets[0]}.json"
    signature = f"{signature}|{compress}|{jsonl}|{copy}"
    state = read_json(journal)
    recorded_since = "records" in state and (
        len(_record_rows(source, key)) > state["records"]
    )
    too_old = bool(
        state
        and not state.get("phase")
        and not copy  # monthly releases; they do not mix
        and time.time() - journal.stat().st_mtime > RESUME_DAYS * 86400
    )
    if recorded_since or too_old:
        shutil.rmtree(work, ignore_errors=True)
        state = {}
    if state.get("signature") != signature:
        state = {}
    phase = state.get("phase")  # None while the files are fetched
    needs_all = getattr(parse, "needs_all_files", False)

    before = read_json(manifest)
    append = bool(
        new_only
        and not (copy or needs_all)
        and before.get("signature") == signature
        and "rows" in before
        and recorded_tags(source, key) <= {tag for tag, _, _ in files}
        and all(
            (out_dir / name).exists() and (out_dir / name).stat().st_size == size
            for name, size in before["files"].items()
        )
    )
    if phase:  # everything is fetched: only the last steps are left
        append = state["append"]
    elif append:
        known = recorded_tags(source, key)
        files = [file for file in files if file[0] not in known]
        logger.info(f"{source}/{key}: {len(files)} new file(s) to add")

    done = state.get("done", [])
    resume = bool(
        state
        and not needs_all
        and state.get("append") == append
        and done == [[tag, url] for tag, url, _ in files[: len(done)]]
    )
    if not (copy or phase or resume):
        shutil.rmtree(made, ignore_errors=True)
        state, done = {}, []
    made.mkdir(parents=True, exist_ok=True)

    rows = state.get("rows", []) if (copy or phase or resume) else []
    copied_urls = state.get("copied", {})
    skip = len(done) if resume and not copy else 0
    writers: dict = {}
    if not copy:
        for dataset in datasets:
            writers[dataset] = (
                ChunkedJSONLWriter(made, source, dataset)
                if jsonl
                else ChunkedCSVWriter(made, source, dataset, compress=compress)
            )
            if append:
                writers[dataset].continue_after(
                    before["writers"][dataset]["index"],
                    before["writers"][dataset].get("columns"),
                )
        if "writers" in state:
            for dataset, writer in writers.items():
                saved = state["writers"][dataset]
                for extra in made.glob(f"{source}_{dataset}_chunk_*.*"):
                    if not phase and extra.name not in saved["paths"]:
                        extra.unlink()
                if phase:
                    writer.total_rows = saved["total"]
                    writer.chunk_paths = [made / name for name in saved["paths"]]
                    writer.continue_after(saved["index"], saved.get("columns"))
                else:
                    writer.restore(saved)
            logger.info(f"{source}/{key}: continuing after {skip} finished file(s)")

    def save(**changes) -> None:
        state.update(
            signature=signature, append=append, rows=rows, copied=copied_urls, **changes
        )
        write_json(journal, state)

    saved_time = time.monotonic()

    def save_soon() -> None:
        """For a copy stage: a staged file is found again without its entry, so
        the progress is written every few seconds and once at the end."""
        nonlocal saved_time
        if time.monotonic() - saved_time >= SAVE_SECONDS:
            save()
            saved_time = time.monotonic()

    # Files that an earlier run put straight into the staging folder, and did not
    # record, count as done.
    old_marker = out_dir / f"{source}_{key}.copying"
    if (
        copy
        and not journal.exists()
        and (old_marker.exists() or (source, key) not in recorded())
    ):
        for path in _published(out_dir, source, datasets[0]):
            replace_file(path, made / path.name)
        old_marker.unlink(missing_ok=True)

    jobs: list[tuple[str, Path]] = []
    staged_as: list[tuple[bool, Path | None]] = []
    numbers: dict[str, int] = {}
    for index, (tag, url, name) in enumerate(files):
        staged = None
        if copy:
            numbers[tag] = numbers.get(tag, 0) + 1
            part = f"_part_{tag}__{numbers[tag]:04d}" if tag else ""
            staged = made / f"{source}_{datasets[0]}{part}.parquet"
        have = bool(
            staged
            and staged.exists()
            and not url.startswith(MANUAL)
            and copied_urls.get(staged.name, url) == url
        )
        staged_as.append((have, staged))
        if not (have or phase or index < skip or url.startswith(MANUAL)):
            jobs.append((url, DATA_RAW_DIR / source / name))
    plain = fetch in (None, download) and not pause_seconds
    prefetch = _Prefetch(jobs, timeout_seconds) if plain else None
    get = prefetch.get if prefetch else (fetch or download)

    monitor = PeakRSSMonitor()
    total = len(files)
    started, fetched, cut = time.monotonic(), 0, False
    to_fetch = sum(not have for have, _ in staged_as[skip:])
    try:
        for index, (tag, url, name) in enumerate(files):
            if phase or index < skip:
                continue
            dest = DATA_RAW_DIR / source / name
            have, staged = staged_as[index]
            if not (have or url.startswith(MANUAL)) and disk_short(made):
                raise DiskFull(
                    f"under {MIN_FREE_BYTES / 1024**3:.0f} GB of disk is free; upload "
                    "the staged files of earlier stages and delete them first"
                )
            if have:
                facts = {"bytes": staged.stat().st_size, "last_modified": ""}
            elif url.startswith(MANUAL):
                if not dest.exists():
                    logger.warning(
                        f"{source}/{key}: not staged; save "
                        f"{url.removeprefix(MANUAL)} in a browser as {dest}"
                    )
                    return False
                facts = {"bytes": dest.stat().st_size, "last_modified": ""}
            else:
                facts = get(url, dest, timeout_seconds)
                time.sleep(pause_seconds)
            if facts is None:
                logger.error(f"{source}/{key}: not staged, {name} was skipped")
                return False
            row = {
                "source": source,
                "datasets": key,
                "tag": tag,
                "file": name,
                "url": url,
                **facts,
            }
            if copy:
                count = _parquet_rows([staged if have else dest])
                copied_urls[staged.name] = url
                if have:
                    logger.info(
                        f"{source}/{staged.name}: {count:,} rows already staged"
                    )
                    rows = [r for r in rows if r["file"] != name]
                else:
                    move = shutil.copy2 if url.startswith(MANUAL) else replace_file
                    move(dest, staged)
                    logger.info(f"{source}/{staged.name}: {count:,} rows copied")
                rows.append({**row, "rows_read": count, "rows_kept": count})
                save_soon()
            else:
                read = kept = 0
                with closing(parse(dest, tag)) as parsed:
                    for batches, batch_read in parsed:
                        for dataset, frame in batches.items():
                            writers[dataset].write(frame)
                            kept += len(frame)
                        read += batch_read
                        gc.collect()
                        pa.default_memory_pool().release_unused()
                        rss = monitor.check()
                        logger.info(
                            f"{source}/{name}: {read:,} read, {kept:,} kept, "
                            f"{rss / 1024**2:.0f} MB"
                        )
                        if any(
                            staged_bytes(writers[d]) >= STAGE_CAP_BYTES for d in capped
                        ):
                            logger.warning(
                                f"{source}/{key}: reached the "
                                f"{STAGE_CAP_BYTES / 1024**3:.0f} GB cap; stopped "
                                f"after {read:,} rows read"
                            )
                            cut = True
                            break
                rows.append({**row, "rows_read": read, "rows_kept": kept})
                save(
                    done=[*state.get("done", []), [tag, url]],
                    writers={d: w.state() for d, w in writers.items()},
                )
                hand = keep_manual and url.startswith(MANUAL)
                if not (keep_file or needs_all or hand):
                    dest.unlink()
            fetched += not have
            if total > 1:
                left = ""
                if fetched:
                    pace = (time.monotonic() - started) / fetched
                    left = f", about {pace * (to_fetch - fetched) / 60:.0f} min left"
                logger.info(
                    f"{source}/{key}: file {index + 1:,} of {total:,} done{left}"
                )
            if cut:
                break
    except DiskFull as error:
        logger.error(f"{source}/{key}: not staged, {error}")
        return False
    finally:
        if prefetch:
            prefetch.close(delete=cut)
        if copy:
            save()
        for writer in writers.values():
            writer.close()

    if not (append or sum(r["rows_kept"] for r in rows)):
        logger.error(f"{source}/{key}: not staged, no dataset got a row")
        shutil.rmtree(work, ignore_errors=True)
        _remove_empty_work(work)
        return False

    if phase not in ("publish", "move"):
        if copy:
            save(phase="compact")
            split_and_combine(made, source, datasets[0], work)
            made_files = _published(made, source, datasets[0])
            totals = {datasets[0]: _parquet_rows(made_files)}
        else:
            totals = {
                d: w.total_rows + (before["rows"][d] if append else 0)
                for d, w in writers.items()
            }
        stamp = time.strftime("%Y%m%d%H%M", time.gmtime()) if moving_window else ""
        save(phase="publish", totals=totals, stamp=stamp)
    if phase != "move":
        if not append:
            for dataset in datasets:
                for old in _published(out_dir, source, dataset):
                    old.unlink()
        save(phase="move")
    out_dir.mkdir(parents=True, exist_ok=True)
    for path in list(made.iterdir()):
        name = path.name
        if state.get("stamp"):
            name = re.sub(r"(_chunk_\d{5})\.", rf"\1_{state['stamp']}.", name)
        replace_file(path, out_dir / name)
    for dataset in datasets:
        rows_total = state["totals"][dataset]
        _write_counts(out_dir, source, dataset, rows_total, moving_window)
    if not copy:
        write_json(
            manifest,
            {
                "signature": signature,
                "files": {
                    path.name: path.stat().st_size
                    for dataset in datasets
                    for path in _published(out_dir, source, dataset)
                },
                "writers": {d: w.state() for d, w in writers.items()},
                "rows": state["totals"],
            },
        )
    save(records=len(_record_rows(source, key)))
    record(rows)
    shutil.rmtree(work, ignore_errors=True)
    _remove_empty_work(work)
    if needs_all:
        for _, url, name in files:
            if not (keep_file or (keep_manual and url.startswith(MANUAL))):
                (DATA_RAW_DIR / source / name).unlink(missing_ok=True)
    # Remove the raw folder when it is empty; a folder with files stays.
    with suppress(OSError):
        (DATA_RAW_DIR / source).rmdir()

    for dataset, writer in writers.items():
        logger.info(
            f"{source}/{dataset}: {writer.total_rows:,} rows in "
            f"{len(writer.chunk_paths)} chunks -> {out_dir}"
        )
    logger.info(f"{source}/{key}: peak memory {monitor.peak_rss_mb:.0f} MB")
    return True


def table_parser(
    dataset: str,
    keep: Callable[[pd.DataFrame], pd.Series] | None = None,
    tag_column: str | None = None,
    **read_options,
) -> Parser:
    """Parser for a delimited file: an optional row filter and tag column."""

    def parse(path: Path, tag: str):
        for frame in read_table(path, **read_options):
            read = len(frame)
            if keep is not None:
                frame = frame.loc[keep(frame)].copy()
            if tag_column:
                frame.insert(0, tag_column, tag)
            yield {dataset: frame}, read

    return parse


@cache
def clinvar_positions() -> dict[str, np.ndarray]:
    """Sorted, distinct VCF positions of the staged ClinVar variants, as one
    int32 array per ClinVar chromosome name."""
    chunks = sorted(
        (DATA_STAGING_DIR / "clinvar").glob("clinvar_variant_summary_chunk_*.csv")
    )
    if not chunks:
        raise RuntimeError("Stage clinvar/variant_summary first: no ClinVar positions")
    parts: dict[str, list[np.ndarray]] = {}
    for chunk in chunks:
        frame = pd.read_csv(
            chunk, usecols=["Chromosome", "PositionVCF"], dtype=str
        ).dropna()
        frame = frame[frame["PositionVCF"].str.isdigit()]
        for chromosome, values in frame.groupby("Chromosome")["PositionVCF"]:
            parts.setdefault(chromosome, []).append(
                values.astype("int64").to_numpy(dtype=np.int32)
            )
    positions = {c: np.unique(np.concatenate(v)) for c, v in parts.items()}
    logger.info(
        f"ClinVar positions: {sum(map(len, positions.values())):,} "
        f"in {len(positions)} chromosomes"
    )
    return positions


BASE_CODES = {"A": 0, "C": 1, "G": 2, "T": 3}
CHROMOSOME_CODES = {
    **{str(number): number for number in range(1, 23)},
    "X": 23,
    "Y": 24,
    "MT": 25,
    "M": 25,
}
POSITION_BITS = 30


def variant_codes(
    chromosome: pd.Series, position: pd.Series, ref: pd.Series, alt: pd.Series
) -> np.ndarray:
    """One int64 per row for a single-nucleotide variant, -1 for any other row.

    The code packs chromosome, position, reference and alternate base; a `chr`
    prefix and the letter case of the input are ignored."""
    chromosome_code = (
        chromosome.str.replace(r"^chr", "", case=False, regex=True)
        .str.upper()
        .map(CHROMOSOME_CODES)
    )
    values = (
        chromosome_code.to_numpy(dtype="float64") * 2**POSITION_BITS
        + pd.to_numeric(position, errors="coerce").to_numpy(dtype="float64")
    ) * 16 + (
        ref.str.upper().map(BASE_CODES).to_numpy(dtype="float64") * 4
        + alt.str.upper().map(BASE_CODES).to_numpy(dtype="float64")
    )
    return np.where(np.isnan(values), -1, values).astype(np.int64)


@cache
def clinvar_variant_codes() -> np.ndarray:
    """Sorted, distinct codes of the staged ClinVar single-nucleotide variants."""
    chunks = sorted(
        (DATA_STAGING_DIR / "clinvar").glob("clinvar_variant_summary_chunk_*.csv")
    )
    if not chunks:
        raise RuntimeError("Stage clinvar/variant_summary first: no ClinVar variants")
    parts = []
    for chunk in chunks:
        frame = pd.read_csv(
            chunk,
            usecols=[
                "Chromosome",
                "PositionVCF",
                "ReferenceAlleleVCF",
                "AlternateAlleleVCF",
            ],
            dtype=str,
            keep_default_na=False,
        )
        codes = variant_codes(
            frame["Chromosome"],
            frame["PositionVCF"],
            frame["ReferenceAlleleVCF"],
            frame["AlternateAlleleVCF"],
        )
        parts.append(codes[codes >= 0])
    codes = np.unique(np.concatenate(parts))
    logger.info(f"ClinVar single-nucleotide variants: {len(codes):,}")
    return codes


def unpack(source, target: Path) -> bool:
    """Copy the open file object `source` to `target`, with a progress line
    every GB. False, and `target` deleted, when the disk would run below
    MIN_FREE_BYTES."""
    written = 0
    with open(target, "wb") as out:
        while block := source.read(UNPACK_BLOCK_BYTES):
            out.write(block)
            written += len(block)
            if disk_short(target):
                out.close()
                target.unlink(missing_ok=True)
                logger.error(
                    f"{target.name}: disk nearly full after {written / 1024**3:.0f} GB"
                )
                return False
            if written % 1024**3 < len(block):
                logger.info(f"{target.name}: unpacked {written / 1024**3:.0f} GB")
    return True
