# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # KNOWLEDGE -- WIKIPEDIA CHUNK AND EMBEDDING LIBRARY
# MAGIC
# MAGIC **ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform**
# MAGIC
# MAGIC **Author:** Sharique Mohammad
# MAGIC
# MAGIC **Date:** October 2026
# MAGIC
# MAGIC **Purpose:** the chunk rules and the embedding of the selected Wikipedia
# MAGIC sections. A section that fits 256 tokens (the two special tokens included) is
# MAGIC one chunk; a longer one is split at sentence ends without overlap; a sentence
# MAGIC over the limit is left out and counted; link-list sections are dropped. The
# MAGIC vectors are mean-pooled and normalised, as in the local build. Pulled in with
# MAGIC `%run ./_wikipedia_chunks`. Definitions only -- no side effects at import.

# COMMAND ----------

# DBTITLE 1,Imports
import hashlib
import json
import re
import time

import numpy as np

# COMMAND ----------

# DBTITLE 1,Constants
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

# DBTITLE 1,Gates and findings shared by the parts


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


def gate_written_rows(component, source, name, written, key_col, expected, rid):
    """Gate: one row per key and every expected row written; returns the row count."""
    from pyspark.sql import functions as F

    total = written.count()
    duplicates = written.groupBy(key_col).count().filter(F.col("count") > 1).count()
    check(
        component,
        source,
        name,
        duplicates == 0 and total == expected and total > 0,
        detail=f"duplicate_groups={duplicates} written={total} expected={expected}",
        metric_value=duplicates,
        rid=rid,
    )
    return total


def gate_vector_rows(component, source, name, written, rid):
    """Gate: every vector has the model size and no text is over the token limit."""
    from pyspark.sql import functions as F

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


def inspect_and_export(written, table, key_col, extra, *, source, component, rid):
    blocks = inspect_knowledge_table(
        written,
        table,
        source=source,
        component=component,
        rid=rid,
        key_cols=[key_col],
        extra_checks=extra,
    )
    write_knowledge_findings(
        source, f"{component.split('/')[-1]}__{table}", table, blocks
    )
