"""Everything that moves between the laptop, Databricks and the model hub.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: December 2026

The one Databricks connection and Files API client of the repository, the download
of a pinned embedding model, its upload to the `knowledge.models` volume, and the
fetch of the Wikipedia articles, their edges and the chunk vectors made by the
notebook. Settings come from .env: DATABRICKS_HOST, DATABRICKS_TOKEN_SQL and
DATABRICKS_HTTP_PATH (the HTTP path of a SQL warehouse); DATABRICKS_TOKEN for the
files. Library only.
"""

from __future__ import annotations

import hashlib
import json
import os
import time
from pathlib import Path

from ai.knowledge import corpus as kc
from ai.knowledge import index as ix

try:
    from databricks.sql.exc import Error as DatabricksError
except ImportError:  # the connector is only needed for a real connection
    DatabricksError = ()  # catches nothing

CATALOG = "energy_commerce_retail_media"
ENV_KEYS = ("DATABRICKS_HOST", "DATABRICKS_TOKEN_SQL", "DATABRICKS_HTTP_PATH")
CONTEXT_KEYS = (
    "method",
    "http-code",
    "error-message",
    "original-exception",
    "no-retry-reason",
    "attempt",
    "elapsed-seconds",
)


# --- connection ---------------------------------------------------------------


def load_env() -> None:
    try:
        from dotenv import load_dotenv

        load_dotenv(kc.ROOT / ".env")
    except ImportError:
        pass


def connection_settings(env=None) -> dict | None:
    """The connector settings from the environment (.env is loaded first)."""
    if env is None:
        load_env()
        env = os.environ
    values = {key: (env.get(key) or "").strip() for key in ENV_KEYS}
    return values if all(values.values()) else None


def open_connection(settings: dict):
    from databricks import sql

    host = settings["DATABRICKS_HOST"].removeprefix("https://").rstrip("/")
    return sql.connect(
        server_hostname=host,
        http_path=settings["DATABRICKS_HTTP_PATH"],
        access_token=settings["DATABRICKS_TOKEN_SQL"],
    )


def describe_error(error: Exception) -> list[str]:
    """The message and the context of a connector error; no setting values."""
    context = getattr(error, "context", None) or {}
    lines = [f"Databricks request failed: {error}"]
    lines += [f"  {key}: {context[key]}" for key in CONTEXT_KEYS if key in context]
    lines.append(
        "Check DATABRICKS_HOST (server hostname only), DATABRICKS_HTTP_PATH, "
        "DATABRICKS_TOKEN_SQL and that the SQL warehouse is running."
    )
    return lines


def create_volume(name: str) -> None:
    settings = connection_settings()
    if settings is None:
        raise ValueError(f"Set {', '.join(ENV_KEYS)} in .env to create the volume")
    with open_connection(settings) as connection, connection.cursor() as cursor:
        cursor.execute(f"CREATE VOLUME IF NOT EXISTS {name}")


# --- Files API ----------------------------------------------------------------

UPLOAD_TIMEOUT = (30, 900)
UPLOAD_REPORT_BYTES = 256 * 1024 * 1024


class UploadReader:
    """A file sent in one request: its length sets Content-Length, and it prints a
    progress line every 256 MB."""

    def __init__(self, handle, label: str):
        self.handle = handle
        self.label = label
        self.size = os.fstat(handle.fileno()).st_size
        self.done, self.next_report = 0, UPLOAD_REPORT_BYTES
        self.started = time.monotonic()

    def __len__(self) -> int:
        return self.size

    def read(self, amount: int = -1) -> bytes:
        block = self.handle.read(amount)
        self.done += len(block)
        if self.done >= self.next_report or (block and self.done == self.size):
            kc.show(
                kc.progress_line(
                    self.label,
                    round(self.done / 1e6),
                    round(self.size / 1e6),
                    self.started,
                    "MB",
                )
            )
            self.next_report = self.done + UPLOAD_REPORT_BYTES
        return block


def file_settings(env=None) -> dict | None:
    """Host and token for the Files API from the environment (.env is loaded first)."""
    if env is None:
        load_env()
        env = os.environ
    host = (env.get("DATABRICKS_HOST") or "").strip()
    token = (env.get("DATABRICKS_TOKEN") or "").strip()
    if not host or not token:
        return None
    return {"host": host.removeprefix("https://").rstrip("/"), "token": token}


class FilesApi:
    def __init__(self, settings: dict, session=None):
        import requests

        self.base = f"https://{settings['host']}/api/2.0/fs"
        self.session = session or requests.Session()
        self.session.headers["Authorization"] = f"Bearer {settings['token']}"

    def size(self, path: str) -> int | None:
        """The size of a remote file, or None when it is not there."""
        response = self.session.head(f"{self.base}/files{path}", timeout=UPLOAD_TIMEOUT)
        if response.status_code == 404:
            return None
        response.raise_for_status()
        return int(response.headers.get("content-length", -1))

    def read_text(self, path: str) -> str | None:
        response = self.session.get(f"{self.base}/files{path}", timeout=UPLOAD_TIMEOUT)
        if response.status_code == 404:
            return None
        response.raise_for_status()
        return response.text

    def make_dir(self, path: str) -> None:
        response = self.session.put(
            f"{self.base}/directories{path}", timeout=UPLOAD_TIMEOUT
        )
        response.raise_for_status()

    def upload(self, path: str, data) -> None:
        """Send bytes or an open binary file (with progress lines) in one request."""
        if hasattr(data, "read"):
            data = UploadReader(data, path.rsplit("/", 1)[-1])
        response = self.session.put(
            f"{self.base}/files{path}",
            params={"overwrite": "true"},
            data=data,
            timeout=UPLOAD_TIMEOUT,
        )
        response.raise_for_status()


# --- embedding model files ----------------------------------------------------

HUB = "https://huggingface.co"
DOWNLOAD_TIMEOUT = (30, 60)  # connect, and wait for the next block
BLOCK = 4 * 1024 * 1024
MODELS_VOLUME = f"{CATALOG}.knowledge.models"


def missing_files(profile: ix.Profile, folder: Path) -> list[tuple]:
    """(name, remote path, size, SHA-256) of the pinned files not there or wrong."""
    return [
        (name, remote, size, sha256)
        for name, (remote, size, sha256) in profile.files.items()
        if not (folder / name).is_file()
        or (folder / name).stat().st_size != size
        or kc.file_digest(folder / name) != sha256
    ]


def fetch_file(
    session, url: str, target: Path, size: int, sha256: str, label: str
) -> None:
    """Stream a file into `<target>.part`, check its size and hash, then move it."""
    part = target.with_name(target.name + ".part")
    digest = hashlib.sha256()
    started, done = time.monotonic(), 0
    with session.get(url, stream=True, timeout=DOWNLOAD_TIMEOUT) as response:
        response.raise_for_status()
        with part.open("wb") as handle:
            for block in response.iter_content(BLOCK):
                handle.write(block)
                digest.update(block)
                done += len(block)
                kc.show(
                    kc.progress_line(
                        label, round(done / 1e6), round(size / 1e6), started, "MB"
                    )
                )
    if done != size or digest.hexdigest() != sha256:
        part.unlink(missing_ok=True)
        raise ValueError(
            f"{label}: size or SHA-256 differs from the pin ({done} bytes)"
        )
    part.replace(target)


def download_model(profile: ix.Profile, folder: Path, args, session=None) -> bool:
    """Fetch the pinned files that are missing; False when they are still missing."""
    todo = missing_files(profile, folder)
    if not todo:
        return True
    total = sum(row[2] for row in todo)
    print(f"{profile.id}: {total / 1e6:.0f} MB to download to {folder}")
    if not kc.writing(args):
        return False
    if session is None:
        import requests

        session = requests.Session()
    folder.mkdir(parents=True, exist_ok=True)
    for name, remote, size, sha256 in todo:
        url = f"{HUB}/{profile.source}/resolve/{profile.revision}/{remote}"
        fetch_file(session, url, folder / name, size, sha256, name)
    return True


def volume_dir(profile: ix.Profile) -> str:
    return f"/Volumes/{CATALOG}/knowledge/models/{profile.id}"


def upload_model(
    api: FilesApi, profile: ix.Profile, folder: Path, args, make_volume=None
) -> None:
    """Send the model files and their hashes when the volume lacks them. The
    notebook embeds only with files that match those hashes."""
    target = volume_dir(profile)
    text = kc.json_text(ix.profile_hashes(profile, folder))
    todo = [
        name
        for name in (ix.MODEL_FILE, ix.TOKENIZER_FILE)
        if api.size(f"{target}/{name}") != (folder / name).stat().st_size
    ]
    if not todo and api.read_text(f"{target}/{ix.HASHES_FILE}") == text:
        print(f"{profile.id}: the volume holds these model files.")
        return
    todo.append(ix.HASHES_FILE)
    print(f"{profile.id}: to send to {target}: {', '.join(todo)}")
    if not kc.writing(args):
        return
    (make_volume or (lambda: create_volume(MODELS_VOLUME)))()
    api.make_dir(target)
    for name in todo:
        if name == ix.HASHES_FILE:
            api.upload(f"{target}/{name}", text.encode("utf-8"))
        else:
            with (folder / name).open("rb") as handle:
                api.upload(f"{target}/{name}", handle)
        print(f"Sent: {name}")


# --- fetch --------------------------------------------------------------------

SELECTED_TABLE = f"{CATALOG}.knowledge.wikipedia_selected"
EDGES_TABLE = f"{CATALOG}.knowledge.wikipedia_edges"
CHUNKS_TABLE = f"{CATALOG}.knowledge.chunks"
ARTICLES_PER_FILE = 1000
FETCH_SIZE = 1000
VECTOR_FETCH_SIZE = 10000
VECTOR_COLUMNS = (
    "chunk_id",
    "article_id",
    "piece",
    "section",
    "section_index",
    "text",
    "token_count",
    "text_hash",
    "article_content_hash",
    "model_onnx_sha256",
    "tokenizer_sha256",
    "source_hash",
    "vector",
)
ARTICLE_QUERY = (
    "SELECT article_id, title, revision_id, revision_timestamp, term_index, "
    "snapshot, to_json(sections) AS sections_json "
    f"FROM {SELECTED_TABLE} ORDER BY article_id"
)
EDGE_QUERY = (
    "SELECT prev_article_id, curr_article_id, click_count "
    f"FROM {EDGES_TABLE} ORDER BY prev_article_id, curr_article_id"
)


def vector_filter(corpus_id: str, slug: str, source_hash: str) -> str:
    return (
        f"corpus = '{corpus_id}' AND embedder = '{slug}' "
        f"AND source_hash = '{source_hash}'"
    )


def count_rows(cursor, query: str) -> int:
    cursor.execute(query)
    return int(cursor.fetchone()[0])


def vector_rows(cursor, corpus_id: str, slug: str, source_hash: str) -> int:
    """Rows of `knowledge.chunks` made from exactly this source; 0 when none."""
    cursor.execute(f"SHOW TABLES IN {CATALOG}.knowledge LIKE 'chunks'")
    if not cursor.fetchall():
        return 0
    where = vector_filter(corpus_id, slug, source_hash)
    return count_rows(cursor, f"SELECT COUNT(*) FROM {CHUNKS_TABLE} WHERE {where}")


def local_current(path: Path, source_hash: str) -> bool:
    """True when the fetched vector file was made from this source."""
    import pyarrow.parquet as pq

    if not path.is_file():
        return False
    parquet = pq.ParquetFile(path)
    if "source_hash" not in parquet.schema_arrow.names:
        return False
    first = next(parquet.iter_batches(batch_size=1, columns=["source_hash"]), None)
    return first is not None and first.column(0)[0].as_py() == source_hash


def write_vectors(cursor, path: Path, where: str, total: int) -> int:
    """Stream the chunk rows with their vectors into one Parquet file."""
    import pyarrow.parquet as pq

    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(".tmp")
    count, writer = 0, None
    started = time.monotonic()
    cursor.execute(
        f"SELECT {', '.join(VECTOR_COLUMNS)} FROM {CHUNKS_TABLE} WHERE {where} "
        "ORDER BY chunk_id"
    )
    try:
        while (table := cursor.fetchmany_arrow(VECTOR_FETCH_SIZE)).num_rows:
            if writer is None:
                writer = pq.ParquetWriter(temp, table.schema)
            writer.write_table(table)
            count += table.num_rows
            kc.show(kc.progress_line(path.name, count, total, started, "rows"))
    finally:
        if writer is not None:
            writer.close()
    if count != total:
        raise ValueError(f"{path.name}: table has {total}, {count} were fetched")
    temp.replace(path)
    return count


def row_to_article(row: dict, terms: kc.Terms) -> dict:
    ecosystem, term = terms.pairs[row["term_index"]]
    sections = json.loads(row["sections_json"])
    return kc.article_unit(row, sections, ecosystem, term, terms)


def write_articles(cursor, terms: kc.Terms, shard_dir: Path, total: int) -> int:
    """Stream the article rows into numbered files; the old files are removed."""
    shard_dir.mkdir(parents=True, exist_ok=True)
    for path in shard_dir.glob("shard_*.jsonl"):
        path.unlink()
    buffer, files, done = [], 0, 0
    started = time.monotonic()
    cursor.execute(ARTICLE_QUERY)
    while rows := cursor.fetchmany(FETCH_SIZE):
        buffer += [row_to_article(row.asDict(), terms) for row in rows]
        done += len(rows)
        while len(buffer) >= ARTICLES_PER_FILE:
            files += 1
            kc.write_shard(
                shard_dir / f"shard_{files:04d}.jsonl", buffer[:ARTICLES_PER_FILE]
            )
            del buffer[:ARTICLES_PER_FILE]
        kc.show(kc.progress_line("articles", done, total, started, "rows"))
    if buffer:
        kc.write_shard(shard_dir / f"shard_{files + 1:04d}.jsonl", buffer)
    return done


def write_edges(cursor, path: Path, total: int) -> int:
    """Stream the edge rows into one JSON Lines file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    count, started = 0, time.monotonic()
    temp = path.with_suffix(".tmp")
    cursor.execute(EDGE_QUERY)
    with temp.open("w", encoding="utf-8", newline="\n") as handle:
        while rows := cursor.fetchmany(FETCH_SIZE):
            for row in rows:
                data = row.asDict()
                edge = {
                    "source_id": int(data["prev_article_id"]),
                    "target_id": int(data["curr_article_id"]),
                    "click_count": int(data["click_count"]),
                }
                handle.write(json.dumps(edge, sort_keys=True) + "\n")
                count += 1
            kc.show(kc.progress_line("edges", count, total, started, "rows"))
    temp.replace(path)
    return count


def source_hash(corpus_id: str, corpus_dir: Path) -> str:
    """What the chunks of a corpus are made from: the curated units, or the
    Wikipedia selection terms."""
    if corpus_id == kc.CURATED_ID:
        return kc.fingerprint(kc.scan_units(corpus_dir))
    return kc.load_terms(corpus_dir / kc.WIKIPEDIA_ID / kc.TERMS_NAME).file_hash


def fetch_corpus(
    corpus_id: str, corpus_dir: Path, args, refresh=False, connect=None
) -> bool:
    """Fetch the vectors of a corpus (and the Wikipedia articles and edges) when the
    local files are not of today's source; True when they are."""
    ai_dir = corpus_dir.parent
    source = source_hash(corpus_id, corpus_dir)
    wiki_dir = corpus_dir / kc.WIKIPEDIA_ID
    paths = {
        profile.slug: ix.vectors_path(ai_dir, corpus_id, profile.slug)
        for profile in ix.corpus_profiles(corpus_id)
    }
    current = all(local_current(path, source) for path in paths.values())
    if corpus_id == kc.WIKIPEDIA_ID:
        current = current and (wiki_dir / kc.EDGES_NAME).is_file()
        current = current and any((wiki_dir / kc.SHARD_DIR_NAME).glob("shard_*.jsonl"))
    if current and not refresh:
        print(f"{corpus_id}: the local files are current.")
        return True
    if connect is None:
        settings = connection_settings()
        if settings is None:
            print(f"Set {', '.join(ENV_KEYS)} in .env to fetch {corpus_id}.")
            return current

        def connect():
            return open_connection(settings)

    try:
        with connect() as connection, connection.cursor() as cursor:
            counts = {
                slug: vector_rows(cursor, corpus_id, slug, source) for slug in paths
            }
            if not all(counts.values()):
                print(
                    f"{corpus_id}: {CHUNKS_TABLE} has no vectors of today's source: "
                    "push, then run the notebook databricks/knowledge."
                )
                return False
            for slug, count in counts.items():
                print(f"{corpus_id}: {count} chunks with {slug} vectors to fetch")
            if not kc.writing(args):
                return current
            if corpus_id == kc.WIKIPEDIA_ID:
                _fetch_articles(cursor, wiki_dir)
            for slug, count in counts.items():
                where = vector_filter(corpus_id, slug, source)
                write_vectors(cursor, paths[slug], where, count)
    except DatabricksError as error:
        print("\n".join(describe_error(error)))
        return False
    return True


def _fetch_articles(cursor, wiki_dir: Path) -> None:
    terms = kc.load_terms(wiki_dir / kc.TERMS_NAME)
    totals = {}
    for table, column in (
        (SELECTED_TABLE, "terms_hash"),
        (EDGES_TABLE, "selection_terms_hash"),
    ):
        total = count_rows(cursor, f"SELECT COUNT(*) FROM {table}")
        same = count_rows(
            cursor,
            f"SELECT COUNT(*) FROM {table} WHERE {column} = '{terms.file_hash}'",
        )
        if not total or same != total:
            raise ValueError(
                f"{table} is empty or built from other selection terms: run notebook"
            )
        totals[table] = total
    write_articles(cursor, terms, wiki_dir / kc.SHARD_DIR_NAME, totals[SELECTED_TABLE])
    write_edges(cursor, wiki_dir / kc.EDGES_NAME, totals[EDGES_TABLE])
