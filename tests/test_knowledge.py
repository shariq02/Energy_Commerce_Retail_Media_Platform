"""Unit tests for the knowledge base: corpus, index, search, quality, transfer, the
one command and the library of the knowledge notebook.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: December 2026

Tokens are counted as words and the model, the Databricks cursor and the Files API are
fakes, so nothing is read from Databricks and no model file is needed. All tests write
only to a temporary folder; the tracked units and questions are only read.
"""

from __future__ import annotations

import re

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from ai.knowledge import corpus as kc
from ai.knowledge import index as ix
from ai.knowledge import quality as ql
from ai.knowledge import run as rn
from ai.knowledge import search as sr
from ai.knowledge import transfer as tr
from tests._notebook_loader import load_wikipedia_library

pytestmark = [pytest.mark.unit, pytest.mark.ai]

LIB = load_wikipedia_library()
TEXT = (
    "'''Wind power''' is the use of [[wind|moving air]]<ref>note</ref> to make "
    "electricity.{{Infobox|a=b}} == History == Early mills were used."
    "[[Category:Energy]] == See also == [[File:Mill.jpg|thumb]]"
)


def words(text):
    return len(text.split())


@pytest.fixture
def small_limit(monkeypatch):
    monkeypatch.setattr(ix, "MAX_TOKENS", 5)


# --- notebook library ---------------------------------------------------------


def test_wikitext_markup_is_removed_and_split_at_the_headings():
    cleaned = LIB["clean_wikitext"](TEXT)
    for marker in ("[[", "{{", "<ref", "'''", "Category", "File:"):
        assert marker not in cleaned
    sections = LIB["split_sections"](TEXT)
    assert [s["section"] for s in sections] == ["Lead", "History"]
    assert [s["index"] for s in sections] == [0, 1]
    assert sections[1]["text"] == "Early mills were used."
    assert LIB["is_redirect"]("#REDIRECT [[Other]]")
    assert LIB["split_sections"]("{{only a template}}") == []


def test_term_pattern_is_whole_word_and_case_free():
    pattern = re.compile(LIB["term_pattern"]("power plant"))
    assert pattern.search("A Power Plant opened")
    assert not pattern.search("empowerment plants")


def test_only_the_rows_that_are_not_stored_yet_are_embedded():
    rows = [{"chunk_id": c, "text_hash": h} for c, h in (("a", "1"), ("b", "2"))]
    assert LIB["missing_rows"](rows, {("a", "1")}) == [rows[1]]
    assert LIB["missing_rows"](rows, {("a", "0")}) == rows


def test_reduce_components_keeps_the_strongest_directions():
    rng = np.random.default_rng(3)
    strong = rng.normal(size=(60, 1)) * 10.0
    vectors = np.hstack([strong, strong * 0.5, rng.normal(size=(60, 4)) * 0.01])
    scores, share = LIB["reduce_components"](vectors, 2)
    assert scores.shape == (60, 2) and share > 0.99
    assert np.allclose(scores.mean(axis=0), 0.0, atol=1e-9)


# --- embedder and chunks ------------------------------------------------------


class Encoding:
    def __init__(self, ids, mask):
        self.ids, self.attention_mask = ids, mask


class PaddingTokenizer:
    """One token per word, padded to the longest text of the batch."""

    def encode_batch(self, texts):
        width = max(words(text) for text in texts) + 2
        out = []
        for text in texts:
            n = words(text) + 2
            ids = [1] * n + [0] * (width - n)
            out.append(Encoding(ids, ids))
        return out


class Session:
    """Hidden state 1 for real tokens and 100 for padding: pooling must skip padding."""

    def run(self, _, feeds):
        mask = feeds["attention_mask"]
        hidden = np.where(mask[:, :, None] == 1, 1.0, 100.0)
        return [np.repeat(hidden, ix.DIMENSION, axis=2).astype(np.float32)]


def fake_embedder():
    embedder = object.__new__(ix.Embedder)
    embedder.profile = ix.MINILM
    embedder.tokenizer = PaddingTokenizer()
    embedder.session = Session()
    embedder.input_names = list(ix.KNOWN_INPUTS)
    return embedder


def test_embedding_skips_padding_keeps_the_text_order_and_reports_the_norm():
    texts = ["a b c d e f", "a", "a b"]
    vectors = fake_embedder().embed(texts, batch_size=2)
    expected = np.full(ix.DIMENSION, 1 / np.sqrt(ix.DIMENSION))
    assert vectors.shape == (3, ix.DIMENSION) and np.allclose(vectors, expected)
    again, seconds, error = LIB["embed_with_norm"](fake_embedder(), texts, 2)
    assert np.allclose(again, vectors) and seconds >= 0 and error < 1e-6


def test_long_section_splits_at_sentences_and_a_long_sentence_is_left_out(small_limit):
    sections = [
        {"index": 0, "section": "Lead", "text": "One two. Three four. Five six."},
        {"index": 1, "section": "Long", "text": "Short one. Long " + "w " * 7 + "end."},
        {"index": 2, "section": "See also", "text": "A link."},
    ]
    rows, left_out, dropped = ix.chunk_article(7, "Wind", sections, words)
    assert [r["text"] for r in rows] == [
        "One two. Three four.",
        "Five six.",
        "Short one.",
    ]
    assert [r["chunk_id"] for r in rows] == [f"wikipedia.7#{n}" for n in range(3)]
    assert left_out == 1 and dropped == 1


def test_article_hash_of_a_chunk_is_the_hash_of_the_shard():
    raw = [{"index": np.int64(0), "section": "Lead", "text": "Wind power."}]
    sections = ix.normalize_sections(raw)
    assert type(sections[0]["index"]) is int
    rows, _, _ = ix.chunk_article(3, "Wind", sections, words)
    assert rows[0]["article_content_hash"] == kc.unit_hash("Wind", sections)
    assert rows[0]["text_hash"] == kc.sha256_text("Wind power.")


def test_volume_hashes_name_a_missing_file(tmp_path):
    with pytest.raises(FileNotFoundError, match=r"ai\.knowledge\.run"):
        ix.volume_hashes(ix.MINILM, tmp_path)
    (tmp_path / ix.MODEL_FILE).write_bytes(b"model")
    (tmp_path / ix.TOKENIZER_FILE).write_bytes(b"tokenizer")
    kc.write_json(tmp_path / ix.HASHES_FILE, {"model_onnx_sha256": "x"})
    found, pinned = ix.volume_hashes(ix.MINILM, tmp_path)
    assert pinned == {"model_onnx_sha256": "x"}
    assert found["model_onnx_sha256"] == kc.sha256_text("model")


# --- units and corpus ---------------------------------------------------------


def hand_unit(body="# Glossary: a\n\n- `wind`: moving air."):
    return {
        "unit_id": "glossary.a",
        "kind": "glossary",
        "ecosystem": "energy",
        "sources": [],
        "body": body,
    }


def test_a_changed_body_loses_the_approval_and_gets_the_next_version(tmp_path):
    plan = kc.plan_unit(tmp_path, hand_unit(), "2026-01-01")
    assert plan.action == "created"
    kc.write_text(plan.path, plan.text)
    unit = kc.read_unit(plan.path)
    assert unit.approval_status == "pending"
    kc.approve_chosen(tmp_path, [unit], "owner")
    assert kc.read_unit(plan.path).approval_status == "approved"
    again = kc.plan_unit(tmp_path, hand_unit(), "2026-01-02")
    assert again.action == "unchanged"
    revised = kc.plan_unit(tmp_path, hand_unit("# Other"), "2026-01-02")
    assert revised.action == "revised" and "version: 2" in revised.text


def test_a_hand_edit_after_the_approval_is_stale_and_raises_the_version(tmp_path):
    plan = kc.plan_unit(tmp_path, hand_unit(), "2026-01-01")
    kc.write_text(plan.path, plan.text)
    kc.approve_chosen(tmp_path, [kc.read_unit(plan.path)], "owner")
    kc.write_text(plan.path, plan.path.read_text(encoding="utf-8") + "More.\n")
    unit = kc.read_unit(plan.path)
    assert unit.approval_status == "stale"
    kc.approve_chosen(tmp_path, [unit], "owner")
    unit = kc.read_unit(plan.path)
    assert unit.header["version"] == 2 and unit.approval_status == "approved"


def test_a_derived_unit_needs_a_source_and_a_source_stays_in_the_repository():
    kc.validate_sources([], "glossary", "u")
    with pytest.raises(ValueError, match="not empty"):
        kc.validate_sources([], "metric", "u")
    private = "docs"
    for path in (f"{private}/a.md", "../a.md", "/a.md"):
        with pytest.raises(ValueError, match="tracked path"):
            kc.validate_sources([{"path": path, "sha256": "a" * 64}], "metric", "u")


def planned_ids() -> set[str]:
    """The unit ids after a build: the derived ones and the hand-written files."""
    derived = {unit["unit_id"] for unit in kc.derived_units()}
    written = {
        unit.unit_id
        for unit in kc.scan_units(kc.CORPUS_DIR)
        if unit.kind not in kc.DERIVED_KINDS
    }
    return derived | written


def test_the_derived_units_come_from_the_current_sources():
    units = kc.derived_units()
    kinds = {unit["kind"] for unit in units}
    assert kinds == set(kc.DERIVED_KINDS)
    ids = {unit["unit_id"] for unit in units}
    assert "approval_rule.all_rules" in ids and "model_card.energy" in ids
    assert not any(unit_id.startswith("rule.") for unit_id in ids)
    body = {unit["unit_id"]: unit["body"] for unit in units}
    assert "Approval rule R01" in body["approval_rule.all_rules"]
    assert "Approval rule R13" not in body["approval_rule.all_rules"]
    assert any(unit["ecosystem"] == "genomics" for unit in units)


def test_a_contract_unit_holds_its_rules_and_a_card_unit_labels_its_tasks():
    units = {unit["unit_id"]: unit for unit in kc.derived_units()}
    assert "\n\nRule key_unique (smard): " in units["contract.smard"]["body"]
    cards = units["model_card.energy"]["body"].split("\n\n")
    assert all(part.startswith("[") for part in cards)
    assert len(units["model_card.energy"]["sources"]) > 1


def test_a_build_removes_the_files_of_a_retired_kind(tmp_path):
    old = tmp_path / "rules" / "rule.smard.key_unique.md"
    kc.write_text(old, "old")
    plans = kc.plan_units(tmp_path)
    assert any(plan.path == old and plan.action == "removed" for plan in plans)


def test_every_question_names_a_unit_that_a_build_makes():
    path = ql.questions_path(kc.CORPUS_DIR.parent, kc.CURATED_ID)
    asked = ql.load_questions(path, planned_ids())
    assert any(q.cohort == asked.holdout_cohort for q in asked.questions)


def article(number, text="Wind power."):
    sections = [{"index": 0, "section": "Lead", "text": text}]
    terms = kc.Terms(1, 10, (("energy", "wind"),), "hash")
    row = {
        "article_id": number,
        "title": f"T{number}",
        "revision_id": 5,
        "revision_timestamp": "2015-01-01T00:00:00",
        "snapshot": "s",
    }
    return kc.article_unit(row, sections, "energy", "wind", terms)


def write_terms(path, version=1, cap=2, terms=None):
    terms = terms or {"energy": ["wind power", "solar"], "weather": ["storm"]}
    lines = [f"version: {version}", f"cap_per_term: {cap}", "terms:"]
    for ecosystem, items in terms.items():
        lines.append(f"  {ecosystem}:")
        lines.extend(f"    - {item}" for item in items)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def test_load_terms_order_errors_and_line_endings(tmp_path):
    path = write_terms(tmp_path / "t.yml")
    terms = kc.load_terms(path)
    assert terms.pairs[0] == ("energy", "wind power") and terms.cap_per_term == 2
    with pytest.raises(ValueError, match="repeated"):
        kc.load_terms(write_terms(tmp_path / "d.yml", terms={"a": ["x"], "b": ["X"]}))
    windows = tmp_path / "w.yml"
    unix_bytes = path.read_bytes().replace(b"\r\n", b"\n")
    windows.write_bytes(unix_bytes.replace(b"\n", b"\r\n"))
    assert kc.load_terms(windows).file_hash == terms.file_hash


def test_wikipedia_approval_is_stale_when_the_articles_change(tmp_path):
    write_terms(tmp_path / kc.TERMS_NAME, cap=10)
    shard = tmp_path / kc.SHARD_DIR_NAME / "shard_0001.jsonl"
    kc.write_shard(shard, [article(1)])
    data, _ = kc.wikipedia_manifest(tmp_path)
    assert data["approval"]["status"] == "pending"
    kc.write_json(tmp_path / kc.MANIFEST_NAME, kc.approve_wikipedia(data, "owner"))
    assert kc.wikipedia_manifest(tmp_path)[0]["approval"]["status"] == "approved"
    kc.write_shard(shard, [article(1), article(2)])
    assert kc.wikipedia_manifest(tmp_path)[0]["approval"]["status"] == "stale"


# --- indexes and search -------------------------------------------------------


def chunk(number, text, kind="metric", ecosystem="energy"):
    meta = {
        "unit_id": f"{kind}.u{number}",
        "kind": kind,
        "ecosystem": ecosystem,
        "source": "s",
        "last_updated": "2026-01-01",
    }
    return ix.Chunk(f"{kind}.u{number}#0", text, meta)


def test_the_keyword_index_ranks_and_filters(tmp_path):
    path = tmp_path / ix.KEYWORD_FILE
    chunks = [
        chunk(1, "wind power price"),
        chunk(2, "gene variant", ecosystem="genomics"),
    ]
    version = ix.write_keyword_index(path, chunks)
    assert version == kc.file_digest(path)
    keyword = sr.FtsKeyword(path)
    assert keyword.search(("wind",), {}, 5, None)[1][0][0] == "metric.u1#0"
    assert keyword.search(("wind",), {"ecosystem": ["genomics"]}, 5, None)[1] == []
    assert keyword.search((), {}, 5, None)[0] == sr.NO_TERMS
    keyword.close()


def stored_file(path, chunks, source="s", vectors=None):
    table = pa.table(
        {
            "chunk_id": [c.chunk_id for c in chunks],
            "text_hash": [kc.sha256_text(c.text) for c in chunks],
            "model_onnx_sha256": ["m"] * len(chunks),
            "tokenizer_sha256": ["t"] * len(chunks),
            "source_hash": [source] * len(chunks),
            "vector": vectors or [[1.0, 0.0]] * len(chunks),
        }
    )
    pq.write_table(table, path)
    return path


def test_fetched_vectors_must_match_the_chunks_and_the_model(tmp_path):
    chunks = [chunk(1, "a"), chunk(2, "b")]
    path = stored_file(tmp_path / "v.parquet", chunks)
    stored = ix.StoredVectors(path, 2)
    hashes = {"model_onnx_sha256": "m", "tokenizer_sha256": "t"}
    stored.check(chunks, hashes)
    assert stored.vectors_for(chunks).shape == (2, 2)
    with pytest.raises(ValueError, match="do not match"):
        stored.check([chunk(1, "changed"), chunks[1]], hashes)
    with pytest.raises(ValueError, match="other model files"):
        stored.check(chunks, {**hashes, "tokenizer_sha256": "x"})
    assert tr.local_current(path, "s") and not tr.local_current(path, "other")


def test_a_vector_collection_ranks_filters_and_reads_its_chunks(tmp_path):
    chunks = [chunk(1, "a"), chunk(2, "b", ecosystem="genomics"), chunk(3, "c")]
    vectors = [[1.0, 0.0], [3.0, 4.0], [0.0, 2.0]]
    path = stored_file(tmp_path / "v.parquet", chunks, vectors=vectors)
    ix.fill(tmp_path, "curated_x", chunks, ix.StoredVectors(path, 2))
    assert ix.collection_names(tmp_path) == {"curated_x"}
    found = ix.open_collection(tmp_path, "curated_x")
    query = np.array([1.0, 0.0], dtype=np.float32)
    assert [c for c, _ in found.nearest(query, {}, 2)] == ["metric.u1#0", "metric.u2#0"]
    genomics = found.nearest(query, {"ecosystem": ["genomics"]}, 5)
    assert genomics == [("metric.u2#0", pytest.approx(0.6))]
    assert found.rows(["metric.u3#0"]) == {"metric.u3#0": ("c", chunks[2].metadata)}
    assert [c for c, _, _ in found.select({"unit_id": ["metric.u2"]})] == [
        "metric.u2#0"
    ]
    with pytest.raises(ValueError, match="cannot be opened"):
        ix.open_collection(tmp_path, "missing")
    with pytest.raises(ValueError, match="unknown filter"):
        found.select({"body": ["a"]})


def test_the_designation_chain_finds_a_hand_edit(tmp_path):
    ix.designate(tmp_path, "curated", {"collection": "a"})
    ix.designate(tmp_path, "curated", {"collection": "b", "dense_extra": ["c"]})
    assert ix.verify_state(tmp_path, "curated") == []
    assert ix.keep_collections(tmp_path, "curated") == {"a", "b", "c"}
    state = ix.read_state(tmp_path, "curated")
    state["history"][0]["collection"] = "z"
    kc.write_json(ix.state_path(tmp_path, "curated"), state)
    assert ix.verify_state(tmp_path, "curated")


def test_fusion_filters_and_glossary_expansion():
    fused = sr.fuse({"dense": ["a", "b"], "keyword": ["b"]}, 60, 5)
    assert [c for c, _, _ in fused] == ["b", "a"]
    filters = sr.normalise_filters({"kind": "metric"}, "curated")
    assert ix.filter_clause(filters, "c.") == (" AND c.kind IN (?)", ["metric"])
    with pytest.raises(ValueError, match="not allowed"):
        sr.normalise_filters({"title": "x"}, "curated")
    glossary = sr.glossary_entries(["- `constraint`: resistance of a gene, here."])
    processed = sr.process_query("What is constraint?", set(), glossary, 8)
    assert "resistance" in processed.expansions


def test_a_retrieved_text_with_a_marker_line_is_refused():
    segment = sr.Segment("a#0", "h", f"{sr.END}", "[a]")
    with pytest.raises(ValueError, match="marker"):
        sr.render([sr.Block("a", sr.DIRECT, (segment,))])


# --- quality ------------------------------------------------------------------


def test_threshold_keeps_the_share_of_the_expected_hits():
    assert ql.threshold_for([]) is None
    assert ql.threshold_for([0.9, 0.5, 0.7], retention=0.66) == 0.7


def test_the_newest_config_runs_with_the_retrievers_of_today(tmp_path):
    number, config = ql.latest_config(tmp_path, kc.CURATED_ID)
    assert number is None and config.embedders == (ix.GTE_MODERNBERT.slug,)
    assert ql.latest_config(tmp_path, kc.WIKIPEDIA_ID)[1].embedders == ()
    assert config.min_found_retrievers is None


class Rows:
    def rows(self, chunk_ids):
        meta = {name: "x" for name in sr.CITATION_FIELDS} | {"version": 1, "piece": 0}
        return {c: ("text", meta) for c in chunk_ids}


class ServeStore:
    collection = Rows()


def searched(**found):
    # `serve` reads only the found hits and the filters.
    return sr.Searched(None, {}, found)


def test_a_result_is_served_when_enough_retrievers_find_something():
    assert sr.withheld(2, 3, None) and not sr.withheld(3, 3, None)
    assert not sr.withheld(2, 3, 2) and sr.withheld(1, 3, 2)
    assert not sr.withheld(1, 1, 2)  # at most the number that ran
    one_empty = searched(
        dense=(sr.OK, [("a#0", 0.5)]),
        keyword=(sr.OK, []),
        **{"dense:gte": (sr.OK, [("a#0", 0.7)])},
    )
    store, old = ServeStore(), sr.RetrievalConfig(related_max=0)
    assert sr.serve(store, one_empty, old) == ([], [], "no_seeds")
    new = sr.RetrievalConfig(related_max=0, min_found_retrievers=2)
    direct, _, _ = sr.serve(store, one_empty, new)
    assert [hit.chunk_id for hit in direct] == ["a#0"]
    two_empty = searched(dense=(sr.OK, [("a#0", 0.5)]), keyword=(sr.OK, []))
    two_empty.found["dense:gte"] = (sr.OK, [])
    assert sr.serve(store, two_empty, new)[2] == "no_seeds"
    # A retriever that did not run is not counted.
    no_terms = searched(dense=(sr.OK, [("a#0", 0.5)]), keyword=(sr.NO_TERMS, []))
    assert sr.serve(store, no_terms, new)[0]
    assert sr.serve(store, no_terms, old)[0]


def test_an_old_config_reads_the_serve_rule_as_all():
    stored = sr.RetrievalConfig().as_dict()
    del stored["min_found_retrievers"]
    assert sr.RetrievalConfig.from_dict(stored).min_found_retrievers is None
    assert ql.same_config(stored, sr.RetrievalConfig().as_dict())
    assert not ql.same_config(stored, {**stored, "min_found_retrievers": 2})
    with pytest.raises(ValueError, match="min_found_retrievers"):
        sr.RetrievalConfig(min_found_retrievers=0)


def outcome(qid, unit, dense, keyword):
    return ql.Outcome(
        qid,
        "glossary_term",
        None,
        unit,
        ql.TUNE,
        ranks={ql.HYBRID_GRAPH: 1 if unit else None},
        expected_score={sr.DENSE: dense, sr.KEYWORD: keyword},
        top_score={sr.DENSE: dense, sr.KEYWORD: keyword},
    )


def test_the_threshold_search_follows_the_serve_rule():
    positive = [outcome("q1", "u", 0.5, None), outcome("q2", "u", 0.5, 9.0)]
    negative = [outcome("q3", None, 0.1, None)]
    names, fixed = [sr.DENSE, sr.KEYWORD], {sr.DENSE: 0.3, sr.KEYWORD: 5.0}
    every = ql.search_thresholds(positive, negative, names, fixed)
    assert (every.hits, every.stopped) == (1, 1)
    one = ql.search_thresholds(positive, negative, names, fixed, minimum=1)
    assert (one.hits, one.stopped) == (2, 1)
    found = ql.establish(positive + negative, fixed, minimum=1)
    assert {item["set_by"] for item in found.values()} == {"owner"}
    assert not any(item["conflict"] for item in found.values())


def test_owner_settings_are_read_and_an_unchanged_config_is_not_written(tmp_path):
    assert ql.owner_settings(tmp_path, kc.CURATED_ID) == {}
    settings = {"min_found_retrievers": 2, "thresholds": {sr.DENSE: 0.3}}
    kc.write_json(ql.config_dir(tmp_path, kc.CURATED_ID) / ql.OWNER_SETTINGS, settings)
    assert ql.owner_settings(tmp_path, kc.CURATED_ID) == settings
    assert ql.versions(tmp_path, kc.CURATED_ID) == []
    found = ql.establish([outcome("q1", "u", 0.5, 9.0)], {sr.DENSE: 0.3})
    base = sr.RetrievalConfig(min_found_retrievers=2)
    first = ql.write_version(tmp_path, kc.CURATED_ID, base, found, {})
    assert ql.write_version(tmp_path, kc.CURATED_ID, base, found, {}) == first
    data = ql.read_version(tmp_path, kc.CURATED_ID, first)
    assert data["config"]["min_found_retrievers"] == 2
    other = sr.RetrievalConfig(min_found_retrievers=1)
    assert ql.write_version(tmp_path, kc.CURATED_ID, other, found, {}) == first + 1


def holdout_run(tmp_path, run_id, config, version):
    ql.save_run(
        tmp_path,
        {
            "run_id": run_id,
            "corpus_id": kc.CURATED_ID,
            "config": config.as_dict(),
            "config_version": version,
        },
    )
    ix.record_holdout_read(
        tmp_path,
        kc.CURATED_ID,
        {"build_id": "b", "run_id": run_id, "holdout_hash": "h"},
    )


def test_the_holdout_is_read_again_only_after_a_config_change(tmp_path):
    first, second = sr.RetrievalConfig(), sr.RetrievalConfig(min_found_retrievers=2)
    assert ql.second_read_refused([], first) == ""
    holdout_run(tmp_path, "curated-holdout-1", first, 2)
    reads = ql.read_runs(tmp_path, kc.CURATED_ID, "b", "h")
    assert reads[0]["config_version"] == 2
    assert "this config" in ql.second_read_refused(reads, first)
    assert ql.second_read_refused(reads, second) == ""
    holdout_run(tmp_path, "curated-holdout-2", second, 3)
    reads = ql.read_runs(tmp_path, kc.CURATED_ID, "b", "h")
    assert "at most 2" in ql.second_read_refused(reads, sr.RetrievalConfig(final_k=4))
    found = ix.holdout_reads(tmp_path, kc.CURATED_ID, "b", "h")
    assert [r["run_id"] for r in found] == ["curated-holdout-1", "curated-holdout-2"]
    assert ix.holdout_reads(tmp_path, kc.CURATED_ID, "b", "other") == []


def gate_run(config, missed=()):
    rows = ["q1", "q2"]
    return {
        "run_id": "r",
        "config": config.as_dict(),
        "config_version": 3,
        "question_set": {"hash": "s"},
        "metrics": {
            "all": {
                ql.HYBRID_GRAPH: {
                    "recall_5": 2 - len(missed),
                    "positive": 2,
                    "no_match": 1,
                    "negative": 1,
                }
            }
        },
        "outcomes": [
            {
                "question_id": q,
                "expected_unit_id": "u",
                "ranks": {ql.HYBRID_GRAPH: None if q in missed else 1},
            }
            for q in rows
        ],
    }


def test_the_gate_checks_the_config_of_the_old_questions_and_the_reads():
    config = sr.RetrievalConfig(min_found_retrievers=2)
    run, old = gate_run(config), gate_run(sr.RetrievalConfig(), missed=("q1", "q2"))
    reads = ({"run_id": "a", "config_version": 2}, {"run_id": "r", "config_version": 3})
    checks = {c["check"]: c for c in ql.decide(run, None, [], old, (run,), reads=reads)}
    passed = {name: c["passed"] for name, c in checks.items()}
    assert passed["old questions: run with the config of the holdout run"] is False
    old_misses = "old questions: additional misses against the designated build"
    assert passed[old_misses] is False
    assert passed["holdout reads of this build"] is True
    assert "first read" in checks["holdout reads of this build"]["detail"]
    checks = ql.decide(run, None, [], gate_run(config), (run,))
    assert all(c["passed"] is not False for c in checks)
    assert "holdout reads of this build" not in {c["check"] for c in checks}


def test_the_findings_show_a_failed_acceptance_check(tmp_path):
    checks = [{"check": "old questions", "passed": False, "detail": "2 misses"}]
    ql.save_accept(tmp_path, kc.CURATED_ID, "b", "r", checks)
    text = ql.render_findings(tmp_path, kc.CURATED_ID)
    assert "### last acceptance check" in text
    assert "| old questions | FAIL | 2 misses |" in text


def test_the_holdout_is_read_again_only_when_the_config_changed(tmp_path, monkeypatch):
    calls = []
    hashes = {"holdout_hash": "h", "set_hash": "s", "holdout_cohort": True}
    asked = type("Asked", (), hashes)
    for name in ("step_check", "step_thresholds"):
        monkeypatch.setattr(ql, name, lambda args: 0)
    monkeypatch.setattr(ql, "step_approve_questions", lambda args: [])
    monkeypatch.setattr(ql, "question_set", lambda args: asked)
    monkeypatch.setattr(sr, "read_record", lambda *a: {"build_id": "b"})
    monkeypatch.setattr(ix, "designated_event", lambda *a: None)
    monkeypatch.setattr(ql, "step_evaluate", lambda args, split: calls.append(split))
    monkeypatch.setattr(ql, "step_accept", lambda args: calls.append("accept") or 0)
    config = sr.RetrievalConfig(min_found_retrievers=2)
    monkeypatch.setattr(ql, "latest_config", lambda *a: (3, config))
    args = type("Args", (), {"corpus_dir": tmp_path / "c", "corpus": "curated"})
    args.dry_run = False
    holdout_run(tmp_path, "curated-holdout-1", sr.RetrievalConfig(), 2)
    assert ql.run_quality(args) == 0
    assert calls == [ql.TUNE, ql.BASE, ql.HOLDOUT, "accept"]
    calls.clear()
    holdout_run(tmp_path, "curated-holdout-2", config, 3)
    assert ql.run_quality(args) == 0
    assert calls == [ql.TUNE, "accept"]


# --- transfer and the command -------------------------------------------------


def test_settings_are_complete_or_nothing():
    assert tr.connection_settings({"DATABRICKS_HOST": "h"}) is None
    env = {"DATABRICKS_HOST": "https://h/", "DATABRICKS_TOKEN": "t"}
    assert tr.file_settings(env) == {"host": "h", "token": "t"}


class Api:
    def __init__(self):
        self.sent = []

    def size(self, path):
        return None

    def read_text(self, path):
        return None

    def make_dir(self, path):
        pass

    def upload(self, path, data):
        self.sent.append(path.rsplit("/", 1)[-1])


def test_a_model_upload_sends_the_files_and_their_hashes(tmp_path):
    (tmp_path / ix.MODEL_FILE).write_bytes(b"model")
    (tmp_path / ix.TOKENIZER_FILE).write_bytes(b"tokenizer")
    api = Api()
    args = rn.parse(["--apply"])
    tr.upload_model(api, ix.MINILM, tmp_path, args, make_volume=lambda: None)
    assert api.sent == [ix.MODEL_FILE, ix.TOKENIZER_FILE, ix.HASHES_FILE]


class Response:
    status_code = 200

    def raise_for_status(self):
        pass


class UploadSession:
    def __init__(self):
        self.headers = {}
        self.sent = []

    def put(self, url, params=None, data=None, timeout=None):
        self.sent.append((len(data), data.read() if hasattr(data, "read") else data))
        return Response()


def test_a_file_upload_sends_its_length_and_prints_its_progress(tmp_path, capsys):
    path = tmp_path / "model.safetensors"
    path.write_bytes(b"weights")
    session = UploadSession()
    api = tr.FilesApi({"host": "h", "token": "t"}, session=session)
    with path.open("rb") as handle:
        api.upload("/Volumes/a/model.safetensors", handle)
    assert session.sent == [(7, b"weights")]
    assert "[model.safetensors]" in capsys.readouterr().out


class Row(dict):
    def asDict(self):
        return dict(self)


class Cursor:
    def __init__(self, rows):
        self.rows = rows

    def execute(self, query):
        self.left = list(self.rows)

    def fetchmany(self, size):
        taken, self.left = self.left[:size], self.left[size:]
        return taken


def test_fetched_articles_are_written_in_numbered_shards(tmp_path, monkeypatch):
    monkeypatch.setattr(tr, "ARTICLES_PER_FILE", 2)
    terms = kc.Terms(1, 10, (("energy", "wind"),), "hash")
    rows = [
        Row(
            article_id=number,
            title="T",
            revision_id=1,
            revision_timestamp="2015-01-01",
            term_index=0,
            snapshot="s",
            sections_json='[{"index": 0, "section": "Lead", "text": "x"}]',
        )
        for number in (1, 2, 3)
    ]
    assert tr.write_articles(Cursor(rows), terms, tmp_path, 3) == 3
    articles, entries = kc.scan_shards(tmp_path)
    assert len(articles) == 3 and [e["articles"] for e in entries] == [2, 1]


def test_the_planned_units_are_the_units_after_the_build(tmp_path):
    plan = kc.plan_unit(tmp_path, hand_unit(), "2026-01-01")
    assert [u.unit_id for u in rn.planned_units(tmp_path, [plan])] == ["glossary.a"]
    args = rn.parse(["--root", str(tmp_path), "--dry-run"])
    assert args.corpus_dir == tmp_path / "ai" / "knowledge_corpus"
