# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # KNOWLEDGE -- WIKIPEDIA SHARED LIBRARY
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** November 2026
# MAGIC
# MAGIC **Purpose:** the one library of the Wikipedia notebooks: constants, run id and
# MAGIC provenance, the selection terms, the wikitext cleaning and section splitting,
# MAGIC the chunk rules, the embedding model, and the write, gate and findings steps of
# MAGIC a table. Pulled in with `%run ./_wikipedia_common` after
# MAGIC `%run ../../gold/_gold_common`, whose `check`, `inspect_table` and findings
# MAGIC writer it reuses. Definitions only -- no side effects at import.

# COMMAND ----------

# DBTITLE 1,Imports
import datetime as _dt
import hashlib
import json
import os
import re
import time
from collections import namedtuple
from pathlib import Path

import numpy as np
import yaml
from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Constants
SOURCE_ROOT = "/Volumes/samples/databricks/datasets/wikipedia-datasets/data-001/en_wikipedia/articles-only-parquet"
KNOWLEDGE_SCHEMA = "knowledge"
CLICKSTREAM_ROOT = "/Volumes/samples/databricks/datasets/wikipedia-datasets/data-001/clickstream/raw-uncompressed-json"
SILVER_TABLE = f"{CATALOG}.{KNOWLEDGE_SCHEMA}.wikipedia_article"
GOLD_TABLE = f"{CATALOG}.{KNOWLEDGE_SCHEMA}.wikipedia_selected"
CLICKSTREAM_TABLE = f"{CATALOG}.{KNOWLEDGE_SCHEMA}.wikipedia_clickstream"
EDGES_TABLE = f"{CATALOG}.{KNOWLEDGE_SCHEMA}.wikipedia_edges"
CHUNKS_TABLE = f"{CATALOG}.{KNOWLEDGE_SCHEMA}.wikipedia_chunks"
CHUNKS_STAGING_TABLE = f"{CATALOG}.{KNOWLEDGE_SCHEMA}.wikipedia_chunks_staging"
ENTITY_LINK_TABLE = f"{CATALOG}.genomics_gold.entity_article_link"
# the 16 numeric components of the lead vector of a linked article (Gold has no
# vector column)
ENTITY_COMPONENT_TABLE = f"{CATALOG}.genomics_gold.article_lead_component"
MODEL_VOLUME = "models"
# model.onnx, tokenizer.json and model_hashes.json of all-MiniLM-L6-v2, put there by
# scripts/knowledge/wikipedia_model_upload.py from the local model folder.
MODEL_DIR = f"/Volumes/{CATALOG}/{KNOWLEDGE_SCHEMA}/{MODEL_VOLUME}/all-MiniLM-L6-v2"
MODEL_HASHES_FILE = "model_hashes.json"
LINK_TYPE = "link"
SNAPSHOT = "wikipedia_samples_2015"
SOURCE_SYSTEM = "wikipedia_samples"
FINDINGS_SOURCE = "wikipedia"
TERMS_RELATIVE = ("ai", "knowledge_corpus", "wikipedia", "selection_terms.yml")
# Columns skipped for the distinct count of a findings block: identifiers, free
# text and vectors.
KNOWLEDGE_SKIP_DISTINCT = frozenset(
    {
        "article_id",
        "title",
        "revision_id",
        "sections",
        "prev_title",
        "curr_title",
        "prev_article_id",
        "curr_article_id",
        "chunk_id",
        "text",
        "text_hash",
        "article_content_hash",
        "vector",
    }
)

# COMMAND ----------

# DBTITLE 1,Run identity and provenance columns


def knowledge_run_id():
    return _dt.datetime.now(_dt.UTC).strftime("knowledge-%Y%m%dT%H%M%SZ")


def add_knowledge_provenance(df, source_dataset, rid):
    return (
        df.withColumn("source_system", F.lit(SOURCE_SYSTEM))
        .withColumn("source_dataset", F.lit(source_dataset))
        .withColumn("_knowledge_loaded_at", F.current_timestamp())
        .withColumn("_knowledge_run_id", F.lit(rid))
    )


# COMMAND ----------

# DBTITLE 1,Text constants
LEAD_NAME = "Lead"
# An inline section heading such as "== History ==" inside one-line text.
HEADING_PATTERN = r"\s={2,}\s*([^=\n]{1,100}?)\s*={2,}\s"
_HEADING = re.compile(HEADING_PATTERN)
_REDIRECT = re.compile(r"(?i)^\s*#redirect")
_ECOSYSTEM = re.compile(r"^[a-z_]+$")
_CLEAN_STEPS = (
    (re.compile(r"(?s)<ref[^>/]*>.*?</ref>"), ""),
    (re.compile(r"<ref[^>]*/>"), ""),
    (re.compile(r"\{\{[^{}]*\}\}"), ""),
    (re.compile(r"\{\{[^{}]*\}\}"), ""),
    (re.compile(r"\{\{[^{}]*\}\}"), ""),
    (re.compile(r"(?i)\[\[(?:file|image|category):[^\]]*\]\]"), ""),
    (re.compile(r"\[\[(?:[^\]|]*\|)?([^\]]*)\]\]"), r"\1"),
    (re.compile(r"\[https?://[^\s\]]+\s?([^\]]*)\]"), r"\1"),
    (re.compile(r"<[^>]+>"), ""),
    (re.compile(r"https?://\S+"), ""),
    (re.compile(r"'{2,5}"), ""),
    (re.compile(r"\s+"), " "),
)
Terms = namedtuple("Terms", ["version", "cap_per_term", "pairs", "file_hash"])

# COMMAND ----------

# DBTITLE 1,Selection terms


def load_terms(path):
    # scripts/knowledge/wikipedia_prepare.py has the same function for the local
    # commands; both hash the file with line endings normalised.
    raw = Path(path).read_bytes().replace(b"\r\n", b"\n")
    data = yaml.safe_load(raw.decode("utf-8")) or {}
    version, cap = data.get("version"), data.get("cap_per_term")
    if not isinstance(version, int) or not isinstance(cap, int) or cap < 1:
        raise ValueError(f"{path}: version and cap_per_term must be positive integers")
    groups = data.get("terms")
    if not isinstance(groups, dict) or not groups:
        raise ValueError(f"{path}: terms must be a mapping of ecosystem to term list")
    pairs, seen = [], set()
    for ecosystem, terms in groups.items():
        if not _ECOSYSTEM.match(str(ecosystem)) or not isinstance(terms, list):
            raise ValueError(f"{path}: bad ecosystem entry {ecosystem!r}")
        for term in terms:
            key = str(term).strip().lower()
            if not key or key in seen:
                raise ValueError(f"{path}: empty or repeated term {term!r}")
            seen.add(key)
            pairs.append((str(ecosystem), str(term).strip()))
    return Terms(version, cap, tuple(pairs), hashlib.sha256(raw).hexdigest())


def load_selection_terms():
    return load_terms(Path(repo_root(), *TERMS_RELATIVE))


def term_pattern(term):
    # Whole word, any case; valid in Python and in Spark rlike.
    return r"(?i)\b" + re.escape(term) + r"\b"


# COMMAND ----------

# DBTITLE 1,Wikitext cleaning and sections


def clean_wikitext(text):
    for pattern, replacement in _CLEAN_STEPS:
        text = pattern.sub(replacement, text)
    return text.strip()


def is_redirect(text):
    return bool(_REDIRECT.match(text))


def split_sections(text):
    # Split at the inline headings; the lead comes first; empty sections are dropped.
    matches = list(_HEADING.finditer(text))
    bounds = [(LEAD_NAME, 0, matches[0].start() if matches else len(text))]
    for index, match in enumerate(matches):
        end = matches[index + 1].start() if index + 1 < len(matches) else len(text)
        bounds.append((clean_wikitext(match.group(1)), match.end(), end))
    sections = []
    for name, start, end in bounds:
        body = clean_wikitext(text[start:end])
        if body:
            sections.append({"index": len(sections), "section": name, "text": body})
    return sections


# COMMAND ----------

# DBTITLE 1,Chunk constants
MAX_TOKENS = 256
DIMENSION = 384
MODEL_FILE = "model.onnx"
TOKENIZER_FILE = "tokenizer.json"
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

# COMMAND ----------

# DBTITLE 1,Hashes


def sha256_text(text):
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def file_sha256(path):
    with open(path, "rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def model_hash_check(model_dir, hashes_file):
    """(found, pinned) hashes of the model and tokenizer files; `pinned` is read from
    `hashes_file` in the model folder."""
    missing = [
        name
        for name in (MODEL_FILE, TOKENIZER_FILE, hashes_file)
        if not os.path.isfile(os.path.join(model_dir, name))
    ]
    if missing:
        raise FileNotFoundError(
            f"{missing} not in {model_dir}: run "
            "python -m scripts.knowledge.wikipedia_model_upload first"
        )
    with open(f"{model_dir}/{hashes_file}", encoding="utf-8") as handle:
        pinned = json.load(handle)
    found = {
        "model_onnx_sha256": file_sha256(f"{model_dir}/{MODEL_FILE}"),
        "tokenizer_sha256": file_sha256(f"{model_dir}/{TOKENIZER_FILE}"),
    }
    return found, pinned


def normalize_sections(raw):
    # Spark rows and numpy integers become the plain shapes of the local shards.
    return [
        {"index": int(s["index"]), "section": str(s["section"]), "text": str(s["text"])}
        for s in raw
    ]


def unit_hash(title, sections):
    # Same as scripts/knowledge/wikipedia_prepare.py: ties a chunk to the shard text.
    payload = json.dumps(
        {"title": title, "sections": sections},
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return sha256_text(payload)


# COMMAND ----------

# DBTITLE 1,Chunk rules


def pack(parts, joiner, count, on_long):
    # Same rule as ai/embeddings/chunks.py: join consecutive parts while they fit.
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


def split_section(text, count, on_long):
    text = text.strip()
    if count(text) <= MAX_TOKENS:
        return [text]
    return pack(_SENTENCE_END.split(text), " ", count, on_long)


def chunk_article(article_id, title, sections, count):
    """Return (chunk rows, sentences left out, link-list sections dropped)."""
    content_hash = unit_hash(title, sections)
    rows, long_sentences, dropped = [], [], 0
    for section in sections:
        if section["section"] in LINK_LIST_SECTIONS:
            dropped += 1
            continue
        for text in split_section(section["text"], count, long_sentences.append):
            piece = len(rows)
            rows.append(
                {
                    "chunk_id": f"wikipedia.{article_id}#{piece}",
                    "article_id": int(article_id),
                    "piece": piece,
                    "section": section["section"],
                    "section_index": section["index"],
                    "text": text,
                    "token_count": count(text),
                    "text_hash": sha256_text(text),
                    "article_content_hash": content_hash,
                }
            )
    return rows, len(long_sentences), dropped


# COMMAND ----------

# DBTITLE 1,Model


def load_tokenizer(model_dir, padded=False):
    from tokenizers import Tokenizer

    tokenizer = Tokenizer.from_file(f"{model_dir}/{TOKENIZER_FILE}")
    tokenizer.no_truncation()
    tokenizer.no_padding()
    if padded:
        tokenizer.enable_padding(pad_id=0, pad_token="[PAD]")
    return tokenizer


def token_counter(tokenizer):
    return lambda text: len(tokenizer.encode(text).ids)


def load_session(model_dir):
    """The ONNX session on the GPU when one is there; returns (session, provider).

    TF32 is off, so the vectors keep full float32 precision like the local ones.
    """
    import onnxruntime

    # Loads the CUDA and cuDNN libraries of the pip packages before the session; a
    # CPU node has none, the session then runs on the CPU provider.
    if hasattr(onnxruntime, "preload_dlls"):
        try:
            onnxruntime.preload_dlls()
        except Exception as error:
            print(f"INFO CUDA libraries not preloaded: {error}")
    session = onnxruntime.InferenceSession(
        f"{model_dir}/{MODEL_FILE}",
        providers=[("CUDAExecutionProvider", {"use_tf32": 0}), "CPUExecutionProvider"],
    )
    return session, session.get_providers()[0]


def reduce_components(vectors, count):
    """The first `count` principal components of `vectors` (rows), the part of the
    variance they hold, and the scores of every row. The fit uses the vectors only,
    never a label."""
    centred = vectors - vectors.mean(axis=0)
    _, singular, rotation = np.linalg.svd(centred, full_matrices=False)
    share = float((singular[:count] ** 2).sum() / (singular**2).sum())
    return centred @ rotation[:count].T, share


def embed_texts(session, tokenizer, texts, batch_size):
    """One normalised float32 vector per text, in the order of `texts`.

    Same steps as ai/embeddings/embedder.py; `tokenizer` must pad.
    """
    order = sorted(range(len(texts)), key=lambda i: len(texts[i]))
    vectors = np.empty((len(texts), DIMENSION), dtype=np.float32)
    for start in range(0, len(order), batch_size):
        index = order[start : start + batch_size]
        encoded = tokenizer.encode_batch([texts[i] for i in index])
        if len(encoded[0].ids) > MAX_TOKENS:
            raise ValueError(f"a text has more than {MAX_TOKENS} tokens")
        ids = np.array([e.ids for e in encoded], dtype=np.int64)
        mask = np.array([e.attention_mask for e in encoded], dtype=np.int64)
        hidden = session.run(
            None,
            {
                "input_ids": ids,
                "attention_mask": mask,
                "token_type_ids": np.zeros_like(ids),
            },
        )[0]
        weights = mask[:, :, None]
        pooled = (hidden * weights).sum(1) / np.clip(weights.sum(1), 1e-9, None)
        norm = np.linalg.norm(pooled, axis=1, keepdims=True)
        vectors[index] = pooled / np.where(norm == 0, 1e-12, norm)
    return vectors


def embed_with_norm(session, tokenizer, texts, batch_size):
    """(vectors, seconds, largest distance of a vector length from 1)."""
    started = time.monotonic()
    vectors = embed_texts(session, tokenizer, texts, batch_size)
    seconds = time.monotonic() - started
    error = float(np.abs(np.linalg.norm(vectors, axis=1) - 1.0).max())
    return vectors, seconds, error


# COMMAND ----------

# DBTITLE 1,Write, gate and findings steps of a table


def write_table(frame, full_name):
    """Replace the table with `frame`; returns the table as written."""
    frame.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
        full_name
    )
    print(f"OK  table written: {full_name}")
    return spark.table(full_name)


def gate_vector_norm(component, source, name, error, rid):
    check(
        component,
        source,
        name,
        error < 1e-3,
        detail=f"max_norm_error={error:.6f}",
        metric_value=error,
        rid=rid,
    )


def gate_written_rows(component, source, name, written, key_cols, expected, rid):
    """Gate: one row per key and, when `expected` is given, every row written;
    returns the row count."""
    total = written.count()
    duplicates = written.groupBy(*key_cols).count().filter(F.col("count") > 1).count()
    check(
        component,
        source,
        name,
        duplicates == 0 and (expected is None or (total == expected and total > 0)),
        detail=f"duplicate_groups={duplicates} written={total} expected={expected}",
        metric_value=duplicates,
        rid=rid,
    )
    return total


def gate_vector_rows(component, source, name, written, rid):
    """Gate: every vector has the model size and no text is over the token limit."""
    bad_rows = written.filter(
        (F.size("vector") != DIMENSION) | (F.col("token_count") > MAX_TOKENS)
    ).count()
    check(
        component,
        source,
        name,
        bad_rows == 0,
        detail=f"bad_rows={bad_rows}",
        metric_value=bad_rows,
        rid=rid,
    )


def inspect_and_export(written, full_name, key_cols, extra, *, component, rid):
    """The findings section of a table: the common inspection of the Silver library
    and the `knowledge` findings file."""
    table = full_name.split(".")[-1]
    blocks = inspect_table(
        written,
        table,
        source=FINDINGS_SOURCE,
        component=component,
        rid=rid,
        key_cols=key_cols,
        extra_checks=extra,
        full_name=full_name,
        skip_distinct=KNOWLEDGE_SKIP_DISTINCT,
    )
    write_silver_findings(
        FINDINGS_SOURCE,
        f"{component.split('/')[-1]}__{table}",
        table,
        blocks,
        stage=KNOWLEDGE_STAGE,
    )


def finish_table(written, full_name, key_cols, extra, *, component, rid, gate):
    """The key gate and the findings of a written table; returns its row count."""
    total = gate_written_rows(
        component, FINDINGS_SOURCE, gate, written, key_cols, None, rid
    )
    inspect_and_export(
        written, full_name, key_cols, extra, component=component, rid=rid
    )
    return total
