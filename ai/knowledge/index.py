"""Embedding models, chunks, the stored indexes of a build and their checks.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: December 2026

Documents are embedded in the Databricks notebook, which imports the chunker and
the embedder from here. The laptop loads the fetched vectors: one versioned local
vector collection per embedding model (NumPy and SQLite files, no server), one
SQLite full-text keyword index and the knowledge graph, with a record in the corpus
manifest. A sample is embedded here and must agree with the fetched vectors. The
designation of a build is kept here, because a build never removes a designated
collection. ONNX Runtime and the tokenizer load inside the functions that use them.
Library only.
"""

from __future__ import annotations

import json
import re
import shutil
import sqlite3
import time
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from itertools import combinations
from pathlib import Path

import numpy as np

from ai.knowledge import corpus as kc

# --- embedding models ---------------------------------------------------------

MAX_TOKENS = 256
DIMENSION = 384
ARCHIVE_SHA256 = "913d7300ceae3b2dbc2c50d1de4baacab4be7b9380491c27fab7418616a16ec3"
# The cache folder the model files are in since their first download.
DEFAULT_MODEL_DIR = (
    Path.home() / ".cache" / "chroma" / "onnx_models" / "all-MiniLM-L6-v2" / "onnx"
)
MODEL_FILE = "model.onnx"
TOKENIZER_FILE = "tokenizer.json"
ARCHIVE_FILE = "onnx.tar.gz"
KNOWN_INPUTS = ("input_ids", "attention_mask", "token_type_ids")
PINNED = ("model_onnx_sha256", "tokenizer_sha256")


@dataclass(frozen=True)
class Profile:
    """What differs between embedding models. Files are named as in the folder."""

    id: str
    slug: str
    dimension: int
    max_tokens: int
    pooling: str  # "mean" or "cls"
    pad_token: str
    query_prefix: str = ""
    document_prefix: str = ""
    source: str | None = None  # Hugging Face repository
    revision: str | None = None  # commit of the repository
    # name in the folder -> (path in the repository, size, SHA-256)
    files: dict = field(default_factory=dict)


MINILM = Profile(
    id="all-MiniLM-L6-v2",
    slug="minilm",
    dimension=DIMENSION,
    max_tokens=MAX_TOKENS,
    pooling="mean",
    pad_token="[PAD]",
)
# Pins read from the Hub API (tree of the commit) and from the downloaded
# tokenizer file on 2026-10-27; the model is the fp32 file of the repository.
GTE_MODERNBERT = Profile(
    id="gte-modernbert-base",
    slug="gte-modernbert-base",
    dimension=768,
    max_tokens=8192,
    pooling="cls",
    pad_token="[PAD]",
    source="Alibaba-NLP/gte-modernbert-base",
    revision="e7f32e3c00f91d699e8c43b53106206bcc72bb22",
    files={
        MODEL_FILE: (
            "onnx/model.onnx",
            596392315,
            "947f31df7effaeec4edb57c50e4ed7e0f2034d9336063f92615b92e3e0d24d78",
        ),
        TOKENIZER_FILE: (
            "tokenizer.json",
            3583228,
            "6c8aaa9a542084f2457eab775d4eeb51f92a70c0fd9de28d5edb0ddec3c08d30",
        ),
    },
)
PROFILES = {profile.slug: profile for profile in (MINILM, GTE_MODERNBERT)}
# The second dense retrievers of a corpus, built from the chunks of the first.
EXTRA_EMBEDDERS = {kc.CURATED_ID: (GTE_MODERNBERT.slug,)}


def corpus_profiles(corpus_id: str) -> tuple[Profile, ...]:
    return (MINILM, *(PROFILES[s] for s in EXTRA_EMBEDDERS.get(corpus_id, ())))


def default_model_dir(profile: Profile = MINILM) -> Path:
    """MiniLM keeps its first cache folder; the others use `~/.cache/ecrmap`."""
    if profile.slug == MINILM.slug:
        return DEFAULT_MODEL_DIR
    return Path.home() / ".cache" / "ecrmap" / "models" / profile.id


def profile_hashes(profile: Profile, model_dir=None) -> dict:
    """SHA-256 of the model files; a pinned file that differs stops here."""
    folder = Path(model_dir or default_model_dir(profile))
    hashes = {
        "model_onnx_sha256": kc.file_digest(folder / MODEL_FILE),
        "tokenizer_sha256": kc.file_digest(folder / TOKENIZER_FILE),
    }
    if profile.files:
        pins = {
            "model_onnx_sha256": profile.files[MODEL_FILE][2],
            "tokenizer_sha256": profile.files[TOKENIZER_FILE][2],
        }
        if hashes != pins:
            raise ValueError(f"{folder}: SHA-256 differs from the pinned files")
    else:
        # The archive next to the MiniLM folder is checked when it is there.
        archive = folder.parent / ARCHIVE_FILE
        if archive.is_file() and kc.file_digest(archive) != ARCHIVE_SHA256:
            raise ValueError(f"{archive}: SHA-256 differs from the pinned archive")
    return hashes


HASHES_FILE = "model_hashes.json"


def volume_hashes(profile: Profile, model_dir) -> tuple[dict, dict]:
    """(found, pinned) hashes of an uploaded model folder; `pinned` is the file the
    laptop wrote there."""
    folder = Path(model_dir)
    missing = [
        name
        for name in (MODEL_FILE, TOKENIZER_FILE, HASHES_FILE)
        if not (folder / name).is_file()
    ]
    if missing:
        raise FileNotFoundError(
            f"{missing} not in {folder}: run python -m ai.knowledge.run first"
        )
    return profile_hashes(profile, folder), kc.read_json(folder / HASHES_FILE)


def load_tokenizer(path: Path):
    from tokenizers import Tokenizer

    tokenizer = Tokenizer.from_file(str(path))
    tokenizer.no_truncation()
    tokenizer.no_padding()
    return tokenizer


def token_counter(model_dir=DEFAULT_MODEL_DIR):
    """A function that counts the tokens of a text, special tokens included."""
    tokenizer = load_tokenizer(Path(model_dir) / TOKENIZER_FILE)
    return lambda text: len(tokenizer.encode(text).ids)


class Embedder:
    """An ONNX model from an explicit folder, on the CPU. A text over the token
    limit raises and is never cut; vectors are pooled as the profile says and
    normalised."""

    def __init__(self, model_dir=DEFAULT_MODEL_DIR, profile: Profile = MINILM):
        import onnxruntime

        self.profile = profile
        self.tokenizer = load_tokenizer(Path(model_dir) / TOKENIZER_FILE)
        pad_id = self.tokenizer.token_to_id(profile.pad_token)
        if pad_id is None:
            raise ValueError(f"the tokenizer has no {profile.pad_token} token")
        self.tokenizer.enable_padding(pad_id=pad_id, pad_token=profile.pad_token)
        # Batches differ in length; the memory arena would keep growing with them.
        options = onnxruntime.SessionOptions()
        options.enable_cpu_mem_arena = False
        options.enable_mem_pattern = False
        self.session = onnxruntime.InferenceSession(
            str(Path(model_dir) / MODEL_FILE),
            options,
            providers=["CPUExecutionProvider"],
        )
        # The input names are read from the session, never assumed.
        self.input_names = [item.name for item in self.session.get_inputs()]
        unknown = set(self.input_names) - set(KNOWN_INPUTS)
        if unknown:
            raise ValueError(f"model inputs that are not handled: {sorted(unknown)}")

    def embed_queries(self, texts: list[str]) -> np.ndarray:
        """Vectors of search queries: the query prefix of the profile first."""
        prefix = self.profile.query_prefix
        return self.embed([prefix + text for text in texts], prefixed=True)

    def embed(
        self, texts: list[str], batch_size: int = 16, prefixed: bool = False
    ) -> np.ndarray:
        """One normalised float32 vector per text, in the order of `texts`."""
        profile = self.profile
        if profile.document_prefix and not prefixed:
            texts = [profile.document_prefix + text for text in texts]
        # Similar lengths share a batch, so little padding is computed.
        order = sorted(range(len(texts)), key=lambda i: len(texts[i]))
        vectors = np.empty((len(texts), profile.dimension), dtype=np.float32)
        for start in range(0, len(order), batch_size):
            index = order[start : start + batch_size]
            encoded = self.tokenizer.encode_batch([texts[i] for i in index])
            if len(encoded[0].ids) > profile.max_tokens:
                raise ValueError(f"a text has more than {profile.max_tokens} tokens")
            ids = np.array([e.ids for e in encoded], dtype=np.int64)
            mask = np.array([e.attention_mask for e in encoded], dtype=np.int64)
            feed = {"input_ids": ids, "attention_mask": mask}
            if "token_type_ids" in self.input_names:
                feed["token_type_ids"] = np.zeros_like(ids)
            hidden = self.session.run(None, feed)[0]
            if profile.pooling == "cls":
                pooled = hidden[:, 0, :]
            else:
                weights = mask[:, :, None]
                pooled = (hidden * weights).sum(1) / np.clip(weights.sum(1), 1e-9, None)
            norm = np.linalg.norm(pooled, axis=1, keepdims=True)
            vectors[index] = pooled / np.where(norm == 0, 1e-12, norm)
        return vectors


# --- chunks -------------------------------------------------------------------

# Lists of links and sources, not prose.
LINK_LIST_SECTIONS = frozenset(
    {
        "External links",
        "See also",
        "References",
        "Further reading",
        "Bibliography",
        "Sources",
        "Notes",
    }
)
_SENTENCE_END = re.compile(r"(?<=[.!?])\s+(?=[A-Z0-9\"'(\[])")


@dataclass(frozen=True)
class Chunk:
    chunk_id: str
    text: str
    metadata: dict


def pack(parts: list[str], joiner: str, count, on_long) -> list[str]:
    """Join consecutive parts while the joined text fits; no overlap.

    A single part over the limit goes to `on_long` and is not packed.
    """
    pieces, current = [], ""
    for part in parts:
        if count(part) > MAX_TOKENS:
            on_long(part)
            continue
        candidate = f"{current}{joiner}{part}" if current else part
        if current and count(candidate) > MAX_TOKENS:
            pieces.append(current)
            candidate = part
        current = candidate
    if current:
        pieces.append(current)
    return pieces


def split_section(text: str, count, on_long) -> list[str]:
    """One piece when the text fits, else packed sentences."""
    text = text.strip()
    if count(text) <= MAX_TOKENS:
        return [text]
    return pack(_SENTENCE_END.split(text), " ", count, on_long)


def normalize_sections(raw) -> list[dict]:
    """Spark rows and numpy integers become the plain shapes of the local shards."""
    return [
        {"index": int(s["index"]), "section": str(s["section"]), "text": str(s["text"])}
        for s in raw
    ]


def chunk_article(article_id, title, sections, count) -> tuple[list[dict], int, int]:
    """(chunk rows, sentences left out, link-list sections dropped) of an article."""
    content_hash = kc.unit_hash(title, sections)
    rows, long_sentences, dropped = [], [], 0
    for section in sections:
        if section["section"] in LINK_LIST_SECTIONS:
            dropped += 1
            continue
        for text in split_section(section["text"], count, long_sentences.append):
            piece = len(rows)
            rows.append(
                {
                    "chunk_id": f"{kc.UNIT_PREFIX}{article_id}#{piece}",
                    "article_id": int(article_id),
                    "piece": piece,
                    "section": section["section"],
                    "section_index": section["index"],
                    "text": text,
                    "token_count": count(text),
                    "text_hash": kc.sha256_text(text),
                    "article_content_hash": content_hash,
                }
            )
    return rows, len(long_sentences), dropped


def curated_chunks(unit: kc.Unit, count) -> list[Chunk]:
    """One chunk when the body fits, else paragraph packing; a long paragraph fails."""

    def paragraph_too_long(paragraph: str) -> None:
        raise ValueError(
            f"{unit.unit_id}: a paragraph has {count(paragraph)} tokens, "
            f"over the limit of {MAX_TOKENS}"
        )

    if count(unit.body) <= MAX_TOKENS:
        pieces = [unit.body]
    else:
        paragraphs = [part for part in unit.body.split("\n\n") if part.strip()]
        pieces = pack(paragraphs, "\n\n", count, paragraph_too_long)
    header = unit.header
    base = {
        "corpus": kc.CURATED_ID,
        "unit_id": unit.unit_id,
        "kind": unit.kind,
        "ecosystem": header["ecosystem"],
        "source": ";".join(s["path"] for s in header["source"]) or "hand-written",
        "section": unit.body.splitlines()[0].lstrip("# ").strip(),
        "version": int(header["version"]),
        "last_updated": str(header["last_updated"]),
        "content_hash": unit.content_hash,
    }
    return [
        Chunk(f"{unit.unit_id}#{number}", text, {**base, "piece": number})
        for number, text in enumerate(pieces)
    ]


@dataclass
class Corpus:
    corpus_id: str
    mode: str
    manifest_path: Path
    manifest: dict
    chunks: list[Chunk]
    unit_count: int
    split_units: int
    units: list[kc.Unit] | None = None
    edges: dict | None = None


def manifest_path(corpus_id: str, corpus_dir: Path) -> Path:
    if corpus_id == kc.CURATED_ID:
        return corpus_dir / kc.MANIFEST_NAME
    if corpus_id == kc.WIKIPEDIA_ID:
        return corpus_dir / kc.WIKIPEDIA_ID / kc.MANIFEST_NAME
    raise ValueError(f"unknown corpus {corpus_id!r}")


def read_manifest(corpus_id: str, corpus_dir: Path) -> dict:
    data = kc.read_json(manifest_path(corpus_id, corpus_dir))
    if data is None:
        raise FileNotFoundError(f"no manifest of {corpus_id}: run the corpus build")
    return data


def not_ready(corpus_id: str, corpus_dir: Path) -> str | None:
    """Why this corpus cannot be built yet, else None."""
    if corpus_id == kc.CURATED_ID:
        units = kc.scan_units(corpus_dir)
        if not units:
            return "there are no units"
        if any(unit.approval_status != "approved" for unit in units):
            return "units wait for approval"
        return None
    manifest = kc.read_json(manifest_path(corpus_id, corpus_dir))
    if not manifest:
        return "there is no Wikipedia manifest"
    if manifest["approval"]["status"] != "approved":
        return "the Wikipedia corpus is not approved"
    return None


def read_curated(corpus_dir: Path, count) -> Corpus:
    """Read the curated units; an unapproved unit or a manifest mismatch stops it."""
    units = kc.scan_units(corpus_dir)
    if not units:
        raise FileNotFoundError(f"no units in {corpus_dir}")
    waiting = [unit.unit_id for unit in units if unit.approval_status != "approved"]
    if waiting:
        raise ValueError(f"{len(waiting)} unit(s) are not approved, e.g. {waiting[:3]}")
    manifest = read_manifest(kc.CURATED_ID, corpus_dir)
    if manifest["fingerprint"] != kc.fingerprint(units):
        raise ValueError("the units differ from the manifest: run the units step")
    chunks, split = [], 0
    for unit in units:
        pieces = curated_chunks(unit, count)
        split += len(pieces) > 1
        chunks.extend(pieces)
    return Corpus(
        kc.CURATED_ID,
        "production",
        manifest_path(kc.CURATED_ID, corpus_dir),
        manifest,
        chunks,
        len(units),
        split,
        units=units,
    )


def read_wikipedia(corpus_dir: Path, say=None) -> Corpus:
    """The approved article shards with the chunks made in Databricks."""
    import pyarrow.parquet as pq

    wiki_dir = corpus_dir / kc.WIKIPEDIA_ID
    manifest = read_manifest(kc.WIKIPEDIA_ID, corpus_dir)
    data, articles = kc.wikipedia_manifest(wiki_dir, say)
    if any(data[key] != manifest[key] for key in ("shards", "selection", "edges")):
        raise ValueError("the shards or edges differ from the manifest")
    if data["approval"]["status"] != "approved" or data["edges"] is None:
        raise ValueError("the Wikipedia corpus is not approved or has no edges")
    path = vectors_path(corpus_dir.parent, kc.WIKIPEDIA_ID, MINILM.slug)
    if not path.is_file():
        raise FileNotFoundError(f"{path} not found: fetch the vectors")
    by_id = {int(a["unit_id"].removeprefix(kc.UNIT_PREFIX)): a for a in articles}
    chunks, pieces, sections = [], Counter(), set()
    columns = [
        "chunk_id",
        "article_id",
        "piece",
        "section",
        "section_index",
        "text",
        "article_content_hash",
    ]
    for batch in pq.ParquetFile(path).iter_batches(columns=columns):
        for row in batch.to_pylist():
            article = by_id.get(int(row["article_id"]))
            if (
                article is None
                or row["article_content_hash"] != article["content_hash"]
            ):
                raise ValueError(f"{row['chunk_id']}: not cut from an approved text")
            stamp = str(article["revision_timestamp"])
            metadata = {
                "corpus": kc.WIKIPEDIA_ID,
                "unit_id": article["unit_id"],
                "kind": article["kind"],
                "ecosystem": article["ecosystem"],
                "source": article["snapshot"],
                "section": row["section"],
                "version": int(article["version"]),
                "last_updated": stamp,
                "content_hash": article["content_hash"],
                "title": article["title"],
                "revision_year": int(stamp[:4]),
                "piece": int(row["piece"]),
            }
            chunks.append(Chunk(row["chunk_id"], row["text"], metadata))
            pieces[article["unit_id"]] += 1
            sections.add((article["unit_id"], row["section_index"]))
    if not chunks:
        raise ValueError(f"{path} holds no chunk")
    per_article = Counter(unit_id for unit_id, _ in sections)
    return Corpus(
        kc.WIKIPEDIA_ID,
        manifest["mode"],
        manifest_path(kc.WIKIPEDIA_ID, corpus_dir),
        manifest,
        chunks,
        len(articles),
        sum(1 for unit_id, n in pieces.items() if n > per_article[unit_id]),
        edges=data["edges"],
    )


def read_corpus(corpus_id: str, corpus_dir: Path, model_dir, say=None) -> Corpus:
    if corpus_id == kc.CURATED_ID:
        return read_curated(corpus_dir, token_counter(model_dir))
    return read_wikipedia(corpus_dir, say)


# --- fetched vectors ----------------------------------------------------------


def data_dir(ai_dir: Path) -> Path:
    return ai_dir / "vector_store" / "data"


def vectors_path(ai_dir: Path, corpus_id: str, slug: str) -> Path:
    return data_dir(ai_dir) / "vectors" / f"{corpus_id}.{slug}.parquet"


class StoredVectors:
    """The fetched vectors of one corpus and model, matched to chunks by id and
    text hash."""

    def __init__(self, path: Path, dimension: int):
        import pyarrow.parquet as pq

        if not path.is_file():
            raise FileNotFoundError(f"{path} not found: fetch the vectors")
        table = pq.read_table(
            path, columns=["chunk_id", "text_hash", *PINNED, "vector"]
        )
        ids = table.column("chunk_id").to_pylist()
        flat = table.column("vector").combine_chunks().flatten()
        flat = flat.to_numpy(zero_copy_only=False)
        if flat.size != len(ids) * dimension:
            raise ValueError(f"{path}: a stored vector does not have the model size")
        self.matrix = flat.astype(np.float32).reshape(-1, dimension)
        self.rows = {chunk_id: number for number, chunk_id in enumerate(ids)}
        if len(self.rows) != len(ids):
            raise ValueError(f"{path}: a chunk appears twice")
        self.text_hashes = table.column("text_hash").to_pylist()
        self.models = {
            key: set(table.column(key).unique().to_pylist()) for key in PINNED
        }

    def check(self, chunks: list[Chunk], hashes: dict) -> None:
        if any(self.models[key] != {hashes[key]} for key in PINNED):
            raise ValueError(
                "the fetched vectors come from other model files than here"
            )
        missing = [
            chunk.chunk_id
            for chunk in chunks
            if chunk.chunk_id not in self.rows
            or self.text_hashes[self.rows[chunk.chunk_id]] != kc.sha256_text(chunk.text)
        ]
        if missing or len(chunks) != len(self.rows):
            raise ValueError(
                f"the fetched vectors do not match the chunks ({len(missing)} differ): "
                "run the notebook again, then fetch"
            )

    def vectors_for(self, chunks: list[Chunk]) -> np.ndarray:
        return self.matrix[[self.rows[chunk.chunk_id] for chunk in chunks]]


PARITY_SAMPLE = 50
PARITY_MIN_COSINE = 0.999


def parity(chunks: list[Chunk], stored: StoredVectors, embedder: Embedder) -> float:
    """Embed a sample here; the fetched vectors must agree."""
    sample = chunks[:: max(1, len(chunks) // PARITY_SAMPLE)][:PARITY_SAMPLE]
    local = embedder.embed([chunk.text for chunk in sample])
    lowest = float((stored.vectors_for(sample) * local).sum(1).min())
    if lowest < PARITY_MIN_COSINE:
        raise ValueError(f"fetched vectors disagree: lowest cosine {lowest:.5f}")
    return lowest


# --- filter columns -----------------------------------------------------------
# The vector collections and the keyword index hold and filter the same columns.

FILTER_FIELDS = ("unit_id", "kind", "ecosystem", "source", "title", "revision_year")
_COLUMNS = """
    chunk_id TEXT NOT NULL UNIQUE, unit_id TEXT NOT NULL, kind TEXT NOT NULL,
    ecosystem TEXT NOT NULL, source TEXT NOT NULL, title TEXT NOT NULL,
    revision_year INTEGER NOT NULL
"""


def filter_values(chunk: Chunk) -> tuple:
    """The chunk id and the value of each filter column."""
    meta = chunk.metadata
    return (
        chunk.chunk_id,
        meta["unit_id"],
        meta["kind"],
        meta["ecosystem"],
        meta["source"],
        meta.get("title", meta["unit_id"]),
        int(meta.get("revision_year", meta["last_updated"][:4])),
    )


def filter_clause(filters: dict[str, list], prefix: str = "") -> tuple[str, list]:
    """(SQL that continues a WHERE, its values) for {column: allowed values}."""
    clause, values = "", []
    for key, allowed in sorted(filters.items()):
        if key not in FILTER_FIELDS:
            raise ValueError(f"unknown filter column {key!r}")
        clause += f" AND {prefix}{key} IN ({', '.join('?' * len(allowed))})"
        values += allowed
    return clause, values


# --- vector collections -------------------------------------------------------
# One folder per build and model: the unit vectors in the order of the rows of a
# SQLite table. A search compares the query with every vector, so it is exact.

VECTOR_FILE = "vectors.npy"
ROW_FILE = "chunks.sqlite"
ADD_BATCH = 10000
_ROWS = f"CREATE TABLE chunks ({_COLUMNS}, body TEXT NOT NULL, meta TEXT NOT NULL);"
_ROWS_BY_UNIT = "CREATE INDEX chunks_unit ON chunks(unit_id);"


def collections_dir(ai_dir: Path) -> Path:
    return data_dir(ai_dir) / "collections"


def collection_name(scope: str, build_id: str) -> str:
    return f"{scope}_{build_id}"


def collection_names(ai_dir: Path) -> set[str]:
    folder = collections_dir(ai_dir)
    if not folder.is_dir():
        return set()
    return {path.name for path in folder.iterdir() if path.is_dir()}


class Collection:
    """The vectors and chunks of one stored collection, opened for reading."""

    def __init__(self, folder: Path):
        self.path = folder / ROW_FILE
        try:
            self.matrix = np.load(folder / VECTOR_FILE, mmap_mode="r")
            rows = self._query("SELECT chunk_id FROM chunks ORDER BY rowid")
        except (OSError, ValueError, sqlite3.Error) as error:
            raise ValueError(f"collection {folder.name} cannot be opened") from error
        self.ids = [chunk_id for (chunk_id,) in rows]
        if len(self.ids) != len(self.matrix):
            raise ValueError(f"collection {folder.name}: vectors and chunks differ")

    def _query(self, sql: str, values=()) -> list[tuple]:
        # Opened per call: an open file could not be removed on Windows.
        db = sqlite3.connect(f"{self.path.resolve().as_uri()}?mode=ro", uri=True)
        try:
            return db.execute(sql, values).fetchall()
        finally:
            db.close()

    def count(self) -> int:
        return len(self.ids)

    def rows(self, ids: list[str]) -> dict[str, tuple[str, dict]]:
        """Text and metadata of the chunks, by chunk id."""
        if not ids:
            return {}
        marks = ", ".join("?" * len(ids))
        found = self._query(
            f"SELECT chunk_id, body, meta FROM chunks WHERE chunk_id IN ({marks})", ids
        )
        return {chunk_id: (text, json.loads(meta)) for chunk_id, text, meta in found}

    def select(self, filters: dict[str, list]) -> list[tuple[str, str, dict]]:
        """(chunk id, text, metadata) of the chunks that pass, in stored order."""
        clause, values = filter_clause(filters)
        found = self._query(
            f"SELECT chunk_id, body, meta FROM chunks WHERE 1{clause} ORDER BY rowid",
            values,
        )
        return [(chunk_id, text, json.loads(meta)) for chunk_id, text, meta in found]

    def nearest(self, vector, filters: dict, k: int) -> list[tuple[str, float]]:
        """The k nearest chunks as (chunk id, cosine), best first; ties by id."""
        matrix, numbers = self.matrix, None
        if filters:
            clause, values = filter_clause(filters)
            found = self._query(f"SELECT rowid FROM chunks WHERE 1{clause}", values)
            numbers = np.array([row - 1 for (row,) in found], dtype=np.int64)
            matrix = matrix[numbers]
        if not len(matrix):
            return []
        query = np.asarray(vector, dtype=np.float32)
        scores = matrix @ (query / (np.linalg.norm(query) or 1.0))
        k = min(k, len(scores))
        lowest = np.partition(scores, -k)[-k]
        best = [
            (self.ids[n if numbers is None else numbers[n]], float(scores[n]))
            for n in np.flatnonzero(scores >= lowest)
        ]
        return sorted(best, key=lambda pair: (-pair[1], pair[0]))[:k]


def open_collection(ai_dir: Path, name: str) -> Collection:
    return Collection(collections_dir(ai_dir) / name)


def fill(ai_dir: Path, name: str, chunks: list[Chunk], stored: StoredVectors) -> None:
    """Write the collection into a temporary folder, then give it its name; a
    failure leaves no partial collection."""
    folder = collections_dir(ai_dir) / name
    temp = folder.with_name(f"{name}.tmp")
    shutil.rmtree(temp, ignore_errors=True)
    temp.mkdir(parents=True)
    started = time.monotonic()
    matrix = None
    try:
        matrix = np.lib.format.open_memmap(
            temp / VECTOR_FILE,
            mode="w+",
            dtype=np.float32,
            shape=(len(chunks), stored.matrix.shape[1]),
        )
        db = sqlite3.connect(temp / ROW_FILE)
        try:
            db.executescript(_ROWS + _ROWS_BY_UNIT)
            for start in range(0, len(chunks), ADD_BATCH):
                batch = chunks[start : start + ADD_BATCH]
                vectors = stored.vectors_for(batch)
                norms = np.linalg.norm(vectors, axis=1, keepdims=True)
                unit_vectors = vectors / np.where(norms == 0, 1.0, norms)
                matrix[start : start + len(batch)] = unit_vectors
                db.executemany(
                    "INSERT INTO chunks VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    [
                        (
                            *filter_values(chunk),
                            chunk.text,
                            json.dumps(chunk.metadata, ensure_ascii=False),
                        )
                        for chunk in batch
                    ],
                )
                done = start + len(batch)
                kc.show(kc.progress_line(name, done, len(chunks), started))
            db.commit()
        finally:
            db.close()
        matrix.flush()
        matrix = None  # closes the file, so that the folder can be renamed
        shutil.rmtree(folder, ignore_errors=True)
        temp.rename(folder)
    except BaseException:
        matrix = None
        shutil.rmtree(temp, ignore_errors=True)
        raise


# --- keyword index (SQLite FTS5) ----------------------------------------------

KEYWORD_FILE = "keyword.sqlite"
REPORT_EVERY = 10000
_WORD = re.compile(r"\w+")
_SCHEMA = f"""
CREATE TABLE chunks ({_COLUMNS});
CREATE VIRTUAL TABLE tokens_fts USING fts5(
    body, content='', tokenize="unicode61 remove_diacritics 0 tokenchars '_'"
);
"""


def tokenize(text: str) -> list[str]:
    return _WORD.findall(text.lower())


def write_keyword_index(path: Path, chunks: list[Chunk]) -> str:
    """Build the index in a temporary file, replace `path`; returns its SHA-256."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(".tmp")
    temp.unlink(missing_ok=True)
    db = sqlite3.connect(temp)
    try:
        db.executescript(_SCHEMA)
        started = time.monotonic()
        for number, chunk in enumerate(chunks, 1):
            db.execute(
                "INSERT INTO chunks(rowid, chunk_id, unit_id, kind, ecosystem, source,"
                " title, revision_year) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (number, *filter_values(chunk)),
            )
            db.execute(
                "INSERT INTO tokens_fts(rowid, body) VALUES (?, ?)",
                (number, " ".join(tokenize(chunk.text))),
            )
            if number % REPORT_EVERY == 0:
                kc.show(kc.progress_line("keyword index", number, len(chunks), started))
        db.commit()
    finally:
        db.close()
    temp.replace(path)
    return kc.file_digest(path)


# --- knowledge graph ----------------------------------------------------------

NODES_FILE = "nodes.jsonl"
EDGES_FILE = "edges.jsonl"
_GRAIN = re.compile(r"^\*\*Grain:\*\*\s*(.+?)\s*$", re.MULTILINE)


def curated_graph(units: list[kc.Unit]) -> tuple[list[dict], list[dict], list[str]]:
    """(nodes, edges, rules without a contract), by rule from the unit headers."""
    ids = {unit.unit_id for unit in units}
    edges: set[tuple[str, str, str]] = set()
    orphans: list[str] = []
    by_source: dict[str, list[str]] = defaultdict(list)
    by_grain: dict[str, list[str]] = defaultdict(list)
    for unit in units:
        for entry in unit.header["source"]:
            by_source[entry["path"]].append(unit.unit_id)
        if unit.kind == "rule":
            contract = f"contract.{unit.unit_id.split('.')[1]}"
            if contract in ids:
                edges.add((unit.unit_id, contract, "rule_of"))
            else:
                orphans.append(unit.unit_id)
        if unit.kind == "metric":
            for grain in _GRAIN.findall(unit.body):
                by_grain[grain].append(unit.unit_id)
    for edge_type, groups in (("same_source", by_source), ("same_grain", by_grain)):
        for members in groups.values():
            for first, second in combinations(sorted(set(members)), 2):
                edges.add((first, second, edge_type))
    nodes = [
        {
            "node_id": unit.unit_id,
            "kind": unit.kind,
            "ecosystem": unit.header["ecosystem"],
            "version": int(unit.header["version"]),
            "content_hash": unit.content_hash,
        }
        for unit in units
    ]
    records = [{"source": a, "target": b, "type": kind} for a, b, kind in sorted(edges)]
    return nodes, records, sorted(orphans)


def write_graph(directory: Path, nodes: list[dict], edges: list[dict]) -> None:
    for name, records in ((NODES_FILE, nodes), (EDGES_FILE, edges)):
        kc.write_text(
            directory / name,
            "".join(
                json.dumps(record, sort_keys=True, ensure_ascii=False) + "\n"
                for record in records
            ),
        )


def graph_version(directory: Path) -> str | None:
    """Hash of the graph files of a folder; None when it has no edge file."""
    if not (directory / EDGES_FILE).is_file():
        return None
    return kc.sha256_text(
        "\n".join(
            kc.sha256_file(directory / name)
            for name in (NODES_FILE, EDGES_FILE)
            if (directory / name).is_file()
        )
    )


# --- build records ------------------------------------------------------------

RECORD_KEY = "embedding"
EXTRA_KEY = "embedding_extra"
RECORD_FILE = "record.json"
SAMPLE_SIZE = 1000


def scope_id(corpus_id: str, profile: Profile) -> str:
    """The name of the collections and build folders of a corpus and a model."""
    return corpus_id if profile.slug == MINILM.slug else f"{corpus_id}.{profile.slug}"


def build_dir(ai_dir: Path, scope: str, build_id: str) -> Path:
    return data_dir(ai_dir) / "builds" / scope / build_id


def record_of(manifest: dict, profile: Profile) -> dict | None:
    if profile.slug == MINILM.slug:
        return manifest.get(RECORD_KEY)
    return (manifest.get(EXTRA_KEY) or {}).get(profile.slug)


def read_build_record(ai_dir: Path, scope: str, build_id: str) -> dict | None:
    return kc.read_json(build_dir(ai_dir, scope, build_id) / RECORD_FILE)


def save_record(ai_dir: Path, corpus: Corpus, profile: Profile, record: dict) -> None:
    """Set the record in the manifest (the other keys stay) and in its build folder."""
    manifest = kc.read_json(corpus.manifest_path)
    if profile.slug == MINILM.slug:
        manifest[RECORD_KEY] = record
    else:
        manifest.setdefault(EXTRA_KEY, {})[profile.slug] = record
    kc.write_json(corpus.manifest_path, manifest)
    corpus.manifest = manifest
    folder = build_dir(ai_dir, record["corpus_id"], record["build_id"])
    kc.write_json(folder / RECORD_FILE, record)


def chunks_digest(chunks: list[Chunk]) -> str:
    lines = sorted(f"{c.chunk_id}\t{kc.sha256_text(c.text)}" for c in chunks)
    return kc.sha256_text("\n".join(lines))


def build_id(corpus: Corpus, hashes: dict) -> str:
    """The same corpus, model files and chunks always give the same build id."""
    parts = [
        corpus.manifest["fingerprint"],
        *(hashes[key] for key in PINNED),
        chunks_digest(corpus.chunks),
    ]
    return kc.sha256_text("|".join(parts))[:12]


def make_record(
    corpus: Corpus, profile: Profile, hashes: dict, new_id: str, extra: dict
) -> dict:
    scope = scope_id(corpus.corpus_id, profile)
    name = collection_name(scope, new_id)
    previous = record_of(corpus.manifest, profile) or {}
    old = previous.get("collection")
    return {
        "build_id": new_id,
        "built_on": kc.today(),
        "collection": name,
        "last_known_good": old
        if old and old != name
        else previous.get("last_known_good"),
        "corpus_id": scope,
        "mode": corpus.mode,
        "corpus_version": corpus.manifest["corpus_version"],
        "corpus_fingerprint": corpus.manifest["fingerprint"],
        "model": {
            "id": profile.id,
            "dimension": profile.dimension,
            "max_tokens": profile.max_tokens,
            "similarity": "cosine",
            **hashes,
        },
        "unit_count": corpus.unit_count,
        "chunk_count": len(corpus.chunks),
        "split_units": corpus.split_units,
        **extra,
    }


# --- designation --------------------------------------------------------------


def state_path(ai_dir: Path, corpus_id: str) -> Path:
    return ai_dir / "knowledge_quality" / "accepted" / f"{corpus_id}.json"


def read_state(ai_dir: Path, corpus_id: str) -> dict:
    return kc.read_json(state_path(ai_dir, corpus_id)) or {
        "corpus_id": corpus_id,
        "designated": None,
        "previous": None,
        "history": [],
        "holdout_reads": [],
    }


def event_hash(event: dict) -> str:
    body = {key: value for key, value in event.items() if key != "event_hash"}
    return kc.sha256_text(json.dumps(body, sort_keys=True, ensure_ascii=False))


def designate(ai_dir: Path, corpus_id: str, body: dict) -> dict:
    """Append a designation event; the designated one becomes `previous`."""
    state = read_state(ai_dir, corpus_id)
    last = state["history"][-1] if state["history"] else None
    event = {**body, "previous_hash": last["event_hash"] if last else None}
    event["event_hash"] = event_hash(event)
    state["history"].append(event)
    state["previous"] = state["designated"]
    state["designated"] = event
    kc.write_json(state_path(ai_dir, corpus_id), state)
    return event


def designated_event(ai_dir: Path, corpus_id: str) -> dict | None:
    return read_state(ai_dir, corpus_id)["designated"]


def keep_collections(ai_dir: Path, corpus_id: str) -> set[str]:
    """Collections of the designated and the previous build, which are never pruned."""
    state = read_state(ai_dir, corpus_id)
    events = [e for e in (state["designated"], state["previous"]) if e]
    kept = {event["collection"] for event in events}
    for event in events:
        kept |= set(event.get("dense_extra", []))
    return kept


def holdout_read(
    ai_dir: Path, corpus_id: str, build: str, holdout_hash: str
) -> dict | None:
    """The recorded read of exactly these holdout questions on a build."""
    for entry in read_state(ai_dir, corpus_id)["holdout_reads"]:
        if entry["build_id"] == build and entry.get("holdout_hash") == holdout_hash:
            return entry
    return None


def record_holdout_read(ai_dir: Path, corpus_id: str, entry: dict) -> None:
    state = read_state(ai_dir, corpus_id)
    state["holdout_reads"].append(entry)
    kc.write_json(state_path(ai_dir, corpus_id), state)


def verify_state(ai_dir: Path, corpus_id: str) -> list[str]:
    """Problems in the chain: a changed event, a broken link, a wrong pointer."""
    state = read_state(ai_dir, corpus_id)
    history = state["history"]
    problems, before = [], None
    for number, event in enumerate(history, 1):
        if event.get("event_hash") != event_hash(event):
            problems.append(f"designation event {number} was changed by hand")
        if event.get("previous_hash") != before:
            problems.append(f"designation event {number} does not follow event before")
        before = event.get("event_hash")
    if state["designated"] != (history[-1] if history else None):
        problems.append("the designated pointer is not the last designation event")
    if state["previous"] != (history[-2] if len(history) > 1 else None):
        problems.append("the previous pointer is not the designation event before")
    return problems


# --- checks -------------------------------------------------------------------


def stored_problems(ai_dir: Path, record: dict, primary: bool) -> list[str]:
    """The collection and, for a primary build, the keyword index and the graph of a
    build folder against its record."""
    problems = []
    try:
        collection = open_collection(ai_dir, record["collection"])
    except ValueError as error:
        problems.append(str(error))
    else:
        if collection.count() != record["chunk_count"]:
            problems.append(
                f"collection {record['collection']} holds {collection.count()} chunks, "
                f"not {record['chunk_count']}"
            )
    if not primary:
        return problems
    folder = build_dir(ai_dir, record["corpus_id"], record["build_id"])
    keyword = folder / KEYWORD_FILE
    if (
        not keyword.is_file()
        or kc.file_digest(keyword) != record["keyword_index"]["version"]
    ):
        problems.append("the keyword index differs from the record")
    if graph_version(folder / "graph") != record["graph"]["version"]:
        problems.append("the graph differs from the record")
    return problems


def verify(corpus: Corpus, profile: Profile, ai_dir: Path, model_dir=None) -> list[str]:
    """Differences between the record and what is on disk; empty is good."""
    record = record_of(corpus.manifest, profile)
    if not record:
        return [f"the manifest has no {profile.slug} build record"]
    hashes = profile_hashes(profile, model_dir)
    primary = profile.slug == MINILM.slug
    problems = []
    if record["corpus_fingerprint"] != corpus.manifest["fingerprint"]:
        problems.append("the corpus changed since the build")
    if any(record["model"].get(key) != hashes[key] for key in PINNED):
        problems.append("the model files differ from the record")
    if record["build_id"] != build_id(corpus, hashes):
        problems.append("the chunks or the model differ from the build")
    if not primary and record["primary_build_id"] != (
        corpus.manifest.get(RECORD_KEY) or {}
    ).get("build_id"):
        problems.append("the primary build changed since this build")
    problems += stored_problems(ai_dir, record, primary)
    if problems:
        return problems
    # Every chunk of a small corpus, evenly spaced chunks of a large one.
    sample = corpus.chunks[:: max(1, len(corpus.chunks) // SAMPLE_SIZE)]
    found = open_collection(ai_dir, record["collection"]).rows(
        [chunk.chunk_id for chunk in sample]
    )
    bad = [c.chunk_id for c in sample if found.get(c.chunk_id) != (c.text, c.metadata)]
    if bad:
        problems.append(f"{len(bad)} stored chunk(s) differ, e.g. {bad[:3]}")
    return problems


@dataclass
class IntegrityReport:
    corpus_id: str
    problems: list[str] = field(default_factory=list)
    added: list[str] = field(default_factory=list)
    removed: list[str] = field(default_factory=list)
    changed: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.problems


def unit_snapshot(manifest: dict) -> list[list]:
    """(unit id, version, content hash) of every curated unit, from the manifest."""
    return [
        [unit["unit_id"], unit["version"], unit["content_hash"]]
        for unit in manifest["units"]
    ]


def diff_units(old: list[list], new: list[list]) -> tuple[list, list, list]:
    """(added, removed, changed) unit ids between two snapshots."""
    before = {row[0]: tuple(row[1:]) for row in old}
    after = {row[0]: tuple(row[1:]) for row in new}
    return (
        sorted(set(after) - set(before)),
        sorted(set(before) - set(after)),
        sorted(u for u in set(before) & set(after) if before[u] != after[u]),
    )


def check_integrity(
    corpus_id: str, corpus_dir: Path, model_dir=DEFAULT_MODEL_DIR, say=None
) -> IntegrityReport:
    """The recorded build against the corpus, and the designation chain."""
    ai_dir = corpus_dir.parent
    report = IntegrityReport(corpus_id)
    if not collections_dir(ai_dir).is_dir():
        report.problems.append("the vector store folder is missing")
        return report
    manifest = {}
    try:
        corpus = read_corpus(corpus_id, corpus_dir, model_dir, say)
    except (FileNotFoundError, ValueError) as error:
        report.problems.append(f"the corpus cannot be read: {error}")
    else:
        manifest = corpus.manifest
        report.problems += verify(corpus, MINILM, ai_dir, model_dir)
    report.problems += verify_state(ai_dir, corpus_id)
    event = designated_event(ai_dir, corpus_id)
    if event is None:
        report.notes.append("no build is designated yet")
    elif corpus_id == kc.CURATED_ID and manifest.get("units"):
        report.added, report.removed, report.changed = diff_units(
            event["unit_snapshot"], unit_snapshot(manifest)
        )
    elif manifest.get("fingerprint") != event["corpus_fingerprint"]:
        report.notes.append("the article set or its text changed since designation")
    return report


def check_kept(
    corpus_id: str, corpus_dir: Path, model_dir, kept_id: str
) -> IntegrityReport:
    """A kept build that is not the recorded one, from its own build folder. The
    corpus has moved on, so its chunks are not compared with it."""
    ai_dir = corpus_dir.parent
    report = IntegrityReport(corpus_id)
    record = read_build_record(ai_dir, corpus_id, kept_id)
    if record is None:
        report.problems.append(f"build {kept_id} is not kept (no build record)")
        return report
    hashes = profile_hashes(MINILM, model_dir)
    if any(record["model"].get(key) != hashes[key] for key in PINNED):
        report.problems.append("the model files differ from the record")
    report.problems += stored_problems(ai_dir, record, True)
    report.problems += verify_state(ai_dir, corpus_id)
    return report


# --- build --------------------------------------------------------------------


def build_corpus(corpus_id: str, corpus_dir: Path, model_dir, args) -> int:
    """Load the fetched vectors into the indexes of one approved corpus. A build
    that verifies is left as it is."""
    ai_dir = corpus_dir.parent
    kc.show(f"Preparing corpus {corpus_id}")
    corpus = read_corpus(corpus_id, corpus_dir, model_dir, kc.show)
    plans = []
    for profile in corpus_profiles(corpus_id):
        folder = model_dir if profile.slug == MINILM.slug else None
        hashes = profile_hashes(profile, folder)
        new_id = build_id(corpus, hashes)
        record = record_of(corpus.manifest, profile) or {}
        unchanged = record.get("build_id") == new_id and not verify(
            corpus, profile, ai_dir, folder
        )
        print(
            f"  {profile.id}: {corpus.unit_count} units, {len(corpus.chunks)} chunks, "
            f"build {new_id}: " + ("unchanged" if unchanged else "new build")
        )
        if not unchanged:
            plans.append((profile, folder, hashes, new_id))
    if not plans or not kc.writing(args):
        return 0
    for profile, folder, hashes, new_id in plans:
        stored = StoredVectors(
            vectors_path(ai_dir, corpus_id, profile.slug), profile.dimension
        )
        stored.check(corpus.chunks, hashes)
        embedder = Embedder(folder or default_model_dir(profile), profile)
        lowest = parity(corpus.chunks, stored, embedder)
        print(f"  parity of {profile.id}: lowest cosine {lowest:.5f}")
        _write_build(ai_dir, corpus_dir, corpus, profile, hashes, new_id, stored)
    return 0


def _write_build(ai_dir, corpus_dir, corpus, profile, hashes, new_id, stored) -> None:
    scope = scope_id(corpus.corpus_id, profile)
    fill(ai_dir, collection_name(scope, new_id), corpus.chunks, stored)
    folder = build_dir(ai_dir, scope, new_id)
    if profile.slug == MINILM.slug:
        version = write_keyword_index(folder / KEYWORD_FILE, corpus.chunks)
        if corpus.units is not None:
            nodes, edges, _ = curated_graph(corpus.units)
            write_graph(folder / "graph", nodes, edges)
            # The readable copy of the curated graph is tracked.
            write_graph(ai_dir / "knowledge_graph", nodes, edges)
            node_count, edge_count = len(nodes), len(edges)
        else:
            (folder / "graph").mkdir(parents=True, exist_ok=True)
            shutil.copyfile(
                corpus_dir / kc.WIKIPEDIA_ID / corpus.edges["file"],
                folder / "graph" / EDGES_FILE,
            )
            node_count, edge_count = corpus.unit_count, corpus.edges["edges"]
        extra = {
            "keyword_index": {"version": version},
            "graph": {
                "nodes": node_count,
                "edges": edge_count,
                "version": graph_version(folder / "graph"),
            },
        }
    else:
        extra = {"primary_build_id": corpus.manifest[RECORD_KEY]["build_id"]}
    record = make_record(corpus, profile, hashes, new_id, extra)
    save_record(ai_dir, corpus, profile, record)
    keep = {record["collection"], record["last_known_good"]} - {None}
    keep |= {
        name
        for name in keep_collections(ai_dir, corpus.corpus_id)
        if name.startswith(f"{scope}_")
    }
    for name in collection_names(ai_dir):
        if name.startswith(f"{scope}_") and name not in keep:
            # A running reader can hold a file; the next build removes the rest.
            shutil.rmtree(collections_dir(ai_dir) / name, ignore_errors=True)
    for kept in folder.parent.iterdir():
        if collection_name(scope, kept.name) not in keep:
            shutil.rmtree(kept)
    print(f"Record written: {record['collection']}")
