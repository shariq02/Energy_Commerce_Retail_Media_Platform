# Shared physical chunk writer
# ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
# Author: Sharique Mohammad
# Date: August 2026
#
# Purpose: write one logical staging dataset out as a sequence of
# physical chunk files, each capped at MAX_CHUNK_ROWS rows and
# MAX_CHUNK_BYTES bytes. A chunk is purely a physical-file/upload
# concern -- all chunks written by one writer instance remain one
# logical dataset and one Volume upload unit; chunk count must never be
# read as dataset count.
#
# Each write() call is handed a batch no larger than one processing
# batch (<=300,000 rows, per the memory guard). The full dataset is
# never held in RAM: only the one incoming batch plus its own encoded
# copy.
#
# ChunkedJSONLWriter below is for sources whose staged records carry
# nested/variable structure that a fixed CSV column order can't hold.
#
# `state()` and `restore()` let a stopped stage continue in the same chunk.
# `compact_parquet` splits and combines copied Parquet files to the same byte cap.

import gzip
import json
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

MAX_CHUNK_ROWS = 300_000
MAX_CHUNK_BYTES = 80 * 1024 * 1024  # 80 MiB
ROW_GROUP_BYTES = 16 * 1024 * 1024  # in memory, one row group of a Parquet part
PARQUET_FILL = 0.9  # leaves room for the Parquet footer and the estimate
READ_BATCH_ROWS = 20_000


class ChunkedCSVWriter:
    def __init__(
        self,
        out_dir: Path,
        source: str,
        dataset: str,
        max_rows: int = MAX_CHUNK_ROWS,
        max_bytes: int = MAX_CHUNK_BYTES,
        extension: str = "csv",
        sep: str = ",",
        columns: list[str] | None = None,
        compress: bool = False,
    ):
        self.out_dir = out_dir
        self.source = source
        self.dataset = dataset
        self.max_rows = max_rows
        self.max_bytes = max_bytes
        # `compress`: each write is one gzip member; the members add up to a valid
        # .csv.gz file. The byte cap still counts the uncompressed bytes.
        self.compress = compress
        self.extension = f"{extension}.gz" if compress else extension
        self.sep = sep

        # The chunk header is written once (first batch) and every later
        # batch is appended headerless, so every batch MUST serialise the
        # same columns in the same order or the appended rows land under the
        # wrong headers. `columns`, when given, is the authoritative order:
        # each batch is reindexed to it (missing -> empty, unknown -> error).
        # When not given, the first batch's column order is locked and any
        # later batch that differs raises rather than corrupting the file.
        self._columns: list[str] | None = list(columns) if columns else None

        self.out_dir.mkdir(parents=True, exist_ok=True)

        self._chunk_index = 0  # last chunk number actually opened (1-based)
        self._current_path: Path | None = None
        self._current_rows = 0
        self._current_bytes = 0  # running count of bytes written to the open chunk
        self._current_has_header = False

        self.total_rows = 0
        self.chunk_paths: list[Path] = []

    def _chunk_path(self, index: int) -> Path:
        return (
            self.out_dir
            / f"{self.source}_{self.dataset}_chunk_{index:05d}.{self.extension}"
        )

    def _open_new_chunk(self) -> None:
        self._chunk_index += 1
        self._current_path = self._chunk_path(self._chunk_index)
        self._current_rows = 0
        self._current_bytes = 0
        self._current_has_header = False
        self.chunk_paths.append(self._current_path)

    def _encode(self, df: pd.DataFrame, header: bool) -> bytes:
        """Serialise one row-slice to CSV bytes. This is the ONLY place a
        frame is turned into CSV -- callers reuse the returned bytes for
        both the size check and the actual write."""
        return df.to_csv(index=False, header=header, sep=self.sep).encode("utf-8")

    def _append(self, data: bytes, rows: int) -> None:
        if self._current_path is None:
            self._open_new_chunk()
        # A fresh chunk (no header written yet) is created/truncated; an
        # existing one is appended to. `data` was encoded with header iff
        # this is the first write to the chunk.
        mode = "ab" if self._current_has_header else "wb"
        with open(self._current_path, mode) as f:
            f.write(gzip.compress(data) if self.compress else data)
        self._current_has_header = True
        self._current_rows += rows
        self._current_bytes += len(data)
        self.total_rows += rows

    def _align_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        """Force every batch onto one stable column order. With an explicit
        `columns` list, reindex to it and reject any column not in it. Without
        one, lock on the first batch and reject any later batch that drifts --
        a drifting batch appended headerless would silently misalign values
        (observed with MaStR, whose XML omits absent optional fields, so a
        `pd.DataFrame(records)` batch carries only the fields that batch's
        records happened to have)."""
        cols = list(df.columns)
        if self._columns is None:
            self._columns = cols
            return df
        unknown = [c for c in cols if c not in self._columns]
        if unknown:
            raise RuntimeError(
                f"{self.source}/{self.dataset}: batch has column(s) absent from the "
                f"locked schema: {unknown}. Pass the full column union via `columns=` "
                "so every batch serialises the same fields in the same order."
            )
        if cols != self._columns:
            return df.reindex(columns=self._columns)
        return df

    def write(self, df: pd.DataFrame) -> None:
        """Write one processing batch (<=max_rows), splitting it across
        chunk-file boundaries as needed. Holds only the batch handed in
        plus one encoded CSV copy of the slice being written."""
        if df.empty:
            return

        df = self._align_columns(df)
        n = len(df)
        start = 0
        while start < n:
            if self._current_path is None:
                self._open_new_chunk()

            room_rows = self.max_rows - self._current_rows
            if room_rows <= 0:
                self._open_new_chunk()
                continue

            end = min(start + room_rows, n)
            head = df.iloc[start:end]
            need_header = not self._current_has_header
            data = self._encode(head, need_header)

            # If `head` would push the open chunk past the byte cap and the
            # chunk already holds rows, rotate and re-encode (with header)
            # on the next iteration.
            if (
                self._current_rows > 0
                and self._current_bytes + len(data) > self.max_bytes
            ):
                self._open_new_chunk()
                continue

            # Fresh/empty chunk still can't hold the whole slice: size a
            # prefix from the measured average row width, then trim if the
            # estimate ran over. Guarantees progress (fit >= 1).
            if self._current_bytes + len(data) > self.max_bytes:
                avg = max(1, len(data) // max(1, len(head)))
                fit = min(
                    len(head), max(1, (self.max_bytes - self._current_bytes) // avg)
                )
                data = self._encode(head.iloc[:fit], need_header)
                while fit > 1 and len(data) > self.max_bytes:
                    fit = max(1, int(fit * 0.9))
                    data = self._encode(head.iloc[:fit], need_header)
                head = head.iloc[:fit]
                end = start + fit

            self._append(data, len(head))
            start = end

    def state(self) -> dict:
        """What `restore` needs to continue after the last write."""
        path = self._current_path
        return {
            "index": self._chunk_index,
            "rows": self._current_rows,
            "bytes": self._current_bytes,
            "size": path.stat().st_size if path else None,
            "total": self.total_rows,
            "columns": self._columns,
            "paths": [p.name for p in self.chunk_paths],
        }

    def restore(self, state: dict) -> None:
        """Go back to `state`: rows written after it are cut away."""
        self._chunk_index = state["index"]
        self._current_rows = state["rows"]
        self._current_bytes = state["bytes"]
        self.total_rows = state["total"]
        self._columns = state["columns"]
        self.chunk_paths = [self.out_dir / name for name in state["paths"]]
        self._current_path = None
        self._current_has_header = False
        if state["size"] is not None:
            self._current_path = self._chunk_path(self._chunk_index)
            self._current_has_header = True
            with open(self._current_path, "r+b") as f:
                f.truncate(state["size"])

    def continue_after(self, index: int, columns: list[str] | None) -> None:
        """Number new chunks after `index` and hold them to `columns`."""
        self._chunk_index = index
        if columns:
            self._columns = list(columns)

    def close(self) -> None:
        self._current_path = None
        self._current_rows = 0
        self._current_bytes = 0
        self._current_has_header = False


class ChunkedJSONLWriter:
    """Same chunk-rotation contract as ChunkedCSVWriter, writing
    newline-delimited JSON instead -- no header, no locked column order,
    so records can carry nested/variable structure."""

    def __init__(
        self,
        out_dir: Path,
        source: str,
        dataset: str,
        max_rows: int = MAX_CHUNK_ROWS,
        max_bytes: int = MAX_CHUNK_BYTES,
        extension: str = "jsonl",
    ):
        self.out_dir = out_dir
        self.source = source
        self.dataset = dataset
        self.max_rows = max_rows
        self.max_bytes = max_bytes
        self.extension = extension

        self.out_dir.mkdir(parents=True, exist_ok=True)

        self._chunk_index = 0
        self._current_path: Path | None = None
        self._current_file = None
        self._current_rows = 0
        self._current_bytes = 0

        self.total_rows = 0
        self.chunk_paths: list[Path] = []

    def _chunk_path(self, index: int) -> Path:
        return (
            self.out_dir
            / f"{self.source}_{self.dataset}_chunk_{index:05d}.{self.extension}"
        )

    def _open_new_chunk(self) -> None:
        if self._current_file is not None:
            self._current_file.close()
        self._chunk_index += 1
        self._current_path = self._chunk_path(self._chunk_index)
        self._current_file = open(  # noqa: SIM115 -- handle stays open across writes, closed on rotation/close()
            self._current_path, "w", encoding="utf-8"
        )
        self._current_rows = 0
        self._current_bytes = 0
        self.chunk_paths.append(self._current_path)

    def write(self, records: list[dict]) -> None:
        """Write one processing batch (<=max_rows records), rotating to
        a new chunk file at the row or byte cap. Holds only the batch
        handed in plus one encoded line at a time."""
        for record in records:
            if self._current_file is None or self._current_rows >= self.max_rows:
                self._open_new_chunk()

            line = json.dumps(record, default=str) + "\n"
            encoded = line.encode("utf-8")
            if (
                self._current_rows > 0
                and self._current_bytes + len(encoded) > self.max_bytes
            ):
                self._open_new_chunk()

            self._current_file.write(line)
            self._current_rows += 1
            self._current_bytes += len(encoded)
            self.total_rows += 1

    def state(self) -> dict:
        """What `restore` needs to continue after the last write."""
        size = None
        if self._current_file is not None:
            self._current_file.flush()
            size = self._current_path.stat().st_size
        return {
            "index": self._chunk_index,
            "rows": self._current_rows,
            "bytes": self._current_bytes,
            "size": size,
            "total": self.total_rows,
            "paths": [p.name for p in self.chunk_paths],
        }

    def restore(self, state: dict) -> None:
        """Go back to `state`: records written after it are cut away."""
        self._chunk_index = state["index"]
        self._current_rows = state["rows"]
        self._current_bytes = state["bytes"]
        self.total_rows = state["total"]
        self.chunk_paths = [self.out_dir / name for name in state["paths"]]
        if state["size"] is not None:
            self._current_path = self._chunk_path(self._chunk_index)
            with open(self._current_path, "r+b") as f:
                f.truncate(state["size"])
            self._current_file = open(  # noqa: SIM115 -- closed on rotation/close()
                self._current_path, "a", encoding="utf-8"
            )

    def continue_after(self, index: int, columns: list[str] | None) -> None:
        """Number new chunks after `index`; JSON lines have no fixed columns."""
        self._chunk_index = index

    def close(self) -> None:
        if self._current_file is not None:
            self._current_file.close()
            self._current_file = None
        self._current_path = None
        self._current_rows = 0
        self._current_bytes = 0


def needs_compaction(files: list[Path], max_bytes: int = MAX_CHUNK_BYTES) -> bool:
    """True when a file is over `max_bytes`, or two neighbours fill at most half a
    part (the parts that `compact_parquet` writes are fuller, so they stay)."""
    sizes = [f.stat().st_size for f in files]
    if any(size > max_bytes for size in sizes):
        return True
    return any(
        first + second <= max_bytes // 2 and pq.read_schema(a).equals(pq.read_schema(b))
        for a, b, first, second in zip(files, files[1:], sizes, sizes[1:], strict=False)
    )


def compact_parquet(
    files: list[Path], out_dir: Path, max_bytes: int = MAX_CHUNK_BYTES
) -> list[Path]:
    """Write the rows of `files`, in order and unchanged, to parts of about
    `max_bytes` at most in `out_dir`. A file with another schema starts a new part,
    so no value is converted."""
    out_dir.mkdir(parents=True, exist_ok=True)
    parts: list[Path] = []
    writer = sink = None
    held: list[pa.RecordBatch] = []
    held_bytes = 0
    # A row group is small beside the part, so the cap can be kept.
    group_bytes = max(1, min(ROW_GROUP_BYTES, max_bytes // 4))
    raw_written = 0  # in-memory bytes in the open part, to estimate its file size

    def close() -> None:
        nonlocal writer, sink, raw_written
        if writer is not None:
            writer.close()
            sink.close()
        writer, sink, raw_written = None, None, 0

    def open_part(schema: pa.Schema) -> None:
        nonlocal writer, sink
        parts.append(out_dir / f"{len(parts) + 1:04d}.parquet")
        sink = pa.OSFile(str(parts[-1]), "wb")
        writer = pq.ParquetWriter(sink, schema, compression="zstd")

    def flush() -> None:
        nonlocal held, held_bytes, raw_written
        if not held:
            return
        table = pa.Table.from_batches(held)
        ratio = sink.tell() / raw_written if raw_written else 1.0
        if raw_written and sink.tell() + held_bytes * ratio > max_bytes * PARQUET_FILL:
            close()
            open_part(table.schema)
        writer.write_table(table)
        raw_written += held_bytes
        held, held_bytes = [], 0

    for path in files:
        source = pq.ParquetFile(path)
        try:
            schema = source.schema_arrow
            if writer is None:
                open_part(schema)
            elif not writer.schema.equals(schema):
                flush()
                close()
                open_part(schema)
            rows = source.metadata.num_rows
            width = sum(
                source.metadata.row_group(i).total_byte_size
                for i in range(source.metadata.num_row_groups)
            ) // max(1, rows)
            size = max(1, min(READ_BATCH_ROWS, group_bytes // max(1, width)))
            for batch in source.iter_batches(batch_size=size):
                held.append(batch)
                held_bytes += batch.nbytes
                if held_bytes >= group_bytes:
                    flush()
        finally:
            source.close()
    flush()
    close()
    return parts
