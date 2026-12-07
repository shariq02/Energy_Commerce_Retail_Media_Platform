"""Search one build of one corpus: cited chunks for a question.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: December 2026

The query is processed by rule, then searched by the dense retrievers and the
keyword retriever with the same filter. Reciprocal Rank Fusion gives the direct
hits; the graph adds linked units of the top hits as `related`. Retrieved text is
data: it is wrapped in marker lines that name the unit, the citation and the chunk
ids. The stores are opened for reading and kept for the next call. The same query on
the same build gives the same result. Library only.
"""

from __future__ import annotations

import json
import re
import sqlite3
import unicodedata
from collections import defaultdict
from dataclasses import asdict, dataclass, field
from pathlib import Path

from ai.knowledge import corpus as kc
from ai.knowledge import index as ix

CURATED_ID = kc.CURATED_ID
DENSE = "dense"
KEYWORD = "keyword"
GRAPH = "graph"
DIRECT = "direct"
RELATED = "related"
OK = "ok"
NO_MATCH = "no_match"
NO_TERMS = "no_terms"
EMPTY_QUERY = "empty_query"
QUERY_TOO_LONG = "query_too_long"


@dataclass(frozen=True)
class RetrievalConfig:
    """Every value that changes a result; it is copied into each result. A score
    threshold of None is off."""

    dense_k: int = 20
    keyword_k: int = 20
    rrf_constant: int = 60
    final_k: int = 5
    related_max: int = 3
    dense_min_score: float | None = None
    keyword_min_score: float | None = None
    expansion_terms_max: int = 8
    embedders: tuple = ()  # slugs of the extra dense retrievers
    extra_min_scores: dict | None = None  # slug -> score threshold

    def __post_init__(self) -> None:
        object.__setattr__(self, "embedders", tuple(self.embedders))
        for name in ("dense_k", "keyword_k", "rrf_constant", "final_k"):
            if getattr(self, name) < 1:
                raise ValueError(f"{name} must be at least 1")
        if self.related_max < 0 or self.expansion_terms_max < 0:
            raise ValueError("related_max and expansion_terms_max must not be negative")

    def as_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict) -> RetrievalConfig:
        return cls(**data)


# --- results and citations ----------------------------------------------------

CITATION_FIELDS = (
    "corpus",
    "unit_id",
    "section",
    "version",
    "source",
    "last_updated",
    "content_hash",
    "chunk_id",
)


@dataclass(frozen=True)
class Citation:
    corpus: str
    unit_id: str
    section: str
    version: int
    source: str
    last_updated: str
    content_hash: str
    chunk_id: str
    # Stays empty until the licence of a corpus is read.
    licence: str = ""

    def text(self) -> str:
        return f"[{self.unit_id}@{self.version} §{self.section}]"


def citation_from(chunk_id: str, metadata: dict) -> Citation:
    """The citation of a chunk from its stored metadata; it must be complete."""
    values = {name: metadata.get(name, "") for name in CITATION_FIELDS}
    values["chunk_id"] = chunk_id
    for name, value in values.items():
        if value in (None, ""):
            raise ValueError(f"{chunk_id or '?'}: citation field {name} is empty")
    return Citation(**values)


@dataclass(frozen=True)
class Hit:
    chunk_id: str
    text: str
    citation: Citation
    role: str
    piece: int
    fused_score: float | None = None
    # Rank (from 1) and score of the chunk in each retriever that returned it.
    ranks: dict = field(default_factory=dict)
    scores: dict = field(default_factory=dict)
    # Related hits only: the unit that led here and the link.
    via_unit: str | None = None
    link_type: str | None = None
    link_weight: float | None = None


@dataclass(frozen=True)
class Segment:
    chunk_id: str
    text_hash: str
    text: str
    citation: str


@dataclass(frozen=True)
class Block:
    unit_id: str
    role: str
    segments: tuple[Segment, ...]

    @property
    def citation(self) -> str:
        """The citations of the segments, each once, in segment order."""
        return " ".join(dict.fromkeys(s.citation for s in self.segments))


@dataclass
class Result:
    query: str
    processed: dict
    filters: dict
    corpus: str
    mode: str
    build_id: str
    collection: str
    status: str
    retrievers: dict
    config: dict
    hits: list[Hit] = field(default_factory=list)
    blocks: list[Block] = field(default_factory=list)
    context: str = ""

    def to_dict(self) -> dict:
        return asdict(self)


# --- context ------------------------------------------------------------------

BEGIN = "[[RETRIEVED DATA"
END = "[[END RETRIEVED DATA]]"
SEGMENT = "[[chunk id="


def build_blocks(hits: list[Hit]) -> list[Block]:
    """Merge the direct hits of each unit; related hits stay one block each."""
    blocks: list[Block] = []
    index: dict[str, int] = {}
    pieces = {hit.chunk_id: hit.piece for hit in hits}
    for hit in hits:
        segment = Segment(
            hit.chunk_id, kc.sha256_text(hit.text), hit.text, hit.citation.text()
        )
        unit = hit.citation.unit_id
        if hit.role == DIRECT and unit in index:
            old = blocks[index[unit]]
            members = sorted((*old.segments, segment), key=lambda s: pieces[s.chunk_id])
            blocks[index[unit]] = Block(unit, old.role, tuple(members))
            continue
        if hit.role == DIRECT:
            index[unit] = len(blocks)
        blocks.append(Block(unit, hit.role, (segment,)))
    return blocks


def render(blocks: list[Block]) -> str:
    """The context text; a segment that holds a marker is refused."""
    parts = []
    for block in blocks:
        for segment in block.segments:
            if any(mark in segment.text for mark in (BEGIN, END, SEGMENT)):
                raise ValueError(f"{segment.chunk_id}: the text holds a marker line")
        ids = ",".join(s.chunk_id for s in block.segments)
        head = f"{BEGIN} role={block.role} citation={block.citation} chunks={ids}]]"
        body = "\n\n".join(
            f"{SEGMENT}{s.chunk_id} sha256={s.text_hash}]]\n{s.text}"
            for s in block.segments
        )
        parts.append(f"{head}\n{body}\n{END}")
    return "\n\n".join(parts)


# --- filters, fusion and query ------------------------------------------------

COMMON_KEYS = ("kind", "ecosystem", "source")
WIKIPEDIA_KEYS = ("title", "revision_year")


def normalise_filters(filters: dict | None, corpus_id: str) -> dict[str, list]:
    """Each value becomes a sorted list; an unknown key or empty value is an error."""
    allowed = COMMON_KEYS + (WIKIPEDIA_KEYS if corpus_id == kc.WIKIPEDIA_ID else ())
    result: dict[str, list] = {}
    for key, value in (filters or {}).items():
        if key not in allowed:
            raise ValueError(
                f"filter key {key!r} is not allowed for {corpus_id}; use {allowed}"
            )
        values = list(value) if isinstance(value, (list, tuple, set)) else [value]
        if not values or any(v is None or v == "" for v in values):
            raise ValueError(f"filter {key!r} has no value")
        result[key] = sorted(set(values), key=str)
    return result


def to_where(filters: dict[str, list]) -> dict | None:
    """The ChromaDB `where` clause of a normalised filter."""
    parts = [
        {key: values[0]} if len(values) == 1 else {key: {"$in": values}}
        for key, values in sorted(filters.items())
    ]
    if not parts:
        return None
    return parts[0] if len(parts) == 1 else {"$and": parts}


def fuse(
    rankings: dict[str, list[str]], constant: int, limit: int
) -> list[tuple[str, float, dict[str, int]]]:
    """Reciprocal Rank Fusion: [(chunk id, score, {retriever: rank})], best first;
    ties by chunk id."""
    scores: dict[str, float] = {}
    ranks: dict[str, dict[str, int]] = {}
    for name in sorted(rankings):
        for rank, chunk_id in enumerate(rankings[name], 1):
            scores[chunk_id] = scores.get(chunk_id, 0.0) + 1.0 / (constant + rank)
            ranks.setdefault(chunk_id, {})[name] = rank
    ordered = sorted(scores, key=lambda chunk_id: (-scores[chunk_id], chunk_id))
    return [(c, scores[c], ranks[c]) for c in ordered[:limit]]


_UNIT_ID = re.compile(rf"\b(?:{'|'.join(kc.KIND_DIRS)})(?:\.[a-z0-9_]+)+")
_TERM = re.compile(r"`([^`]+)`")
MIN_WORD = 3


@dataclass(frozen=True)
class ProcessedQuery:
    original: str
    text: str
    terms: tuple[str, ...]
    identifiers: tuple[str, ...]
    expansions: tuple[str, ...]

    def as_dict(self) -> dict:
        return {
            "text": self.text,
            "terms": list(self.terms),
            "identifiers": list(self.identifiers),
            "expansions": list(self.expansions),
        }


def glossary_entries(documents: list[str]) -> list[tuple[re.Pattern, tuple[str, ...]]]:
    """(term pattern, definition words) of every glossary line `- `term`: text`."""
    entries = []
    for document in documents:
        for line in document.splitlines():
            head, colon, definition = line.partition(": ")
            if not (colon and head.startswith("- ")):
                continue
            clause = re.split(r"[.,;(]", definition, maxsplit=1)[0]
            words = tuple(w for w in ix.tokenize(clause) if len(w) >= MIN_WORD)
            for term in _TERM.findall(head):
                regex = re.escape(term.lower()).replace(r"\*", r"\w*")
                entries.append((re.compile(regex), words))
    return entries


def process_query(
    query: str, unit_ids: set[str], glossary: list, max_expansion: int
) -> ProcessedQuery:
    """No model: normalise, detect unit ids and metric keys, expand glossary terms.
    These only add keyword terms; the dense query stays the user text."""
    text = " ".join(unicodedata.normalize("NFKC", query).split())
    words = ix.tokenize(text)
    keys = {u.split(".", 1)[1]: u for u in unit_ids if u.startswith("metric.")}
    found = [
        m.group(0) for m in _UNIT_ID.finditer(text.lower()) if m.group(0) in unit_ids
    ]
    found += [keys[w] for w in words if w in keys]
    identifiers = tuple(dict.fromkeys(found))
    terms = list(dict.fromkeys(words))
    for identifier in identifiers:
        parts = ix.tokenize(identifier.replace("_", " "))
        terms += [p for p in parts if p not in terms]
    expansions: list[str] = []
    for pattern, definition in glossary:
        if any(pattern.fullmatch(word) for word in words):
            expansions += [w for w in definition if w not in terms + expansions]
    expansions = expansions[:max_expansion]
    return ProcessedQuery(
        query, text, tuple(terms + expansions), identifiers, tuple(expansions)
    )


# --- retrievers ---------------------------------------------------------------

# Lower comes first; a rule belongs to its contract before it shares a source.
TYPE_ORDER = {"rule_of": 0, "link": 0, "same_grain": 1, "same_source": 2}


class Graph:
    def __init__(self, links: dict, unit_ids: set):
        # unit id -> [(neighbour unit id, link type, weight)]
        self.links = links
        self.unit_ids = unit_ids

    def neighbours(self, seeds: list[str], exclude: set[str]) -> list[tuple]:
        """[(unit id, seed unit, link type, weight)], each unit once."""
        found, seen = [], set(exclude)
        for seed in seeds:
            ordered = sorted(
                self.links.get(seed, ()),
                key=lambda link: (TYPE_ORDER.get(link[1], 9), -link[2], link[0]),
            )
            for unit_id, kind, weight in ordered:
                if unit_id not in seen:
                    seen.add(unit_id)
                    found.append((unit_id, seed, kind, weight))
        return found


def read_graph(directory: Path) -> Graph:
    """The curated graph (typed links) or the Wikipedia click links."""
    links: dict = defaultdict(list)
    for line in (directory / ix.EDGES_FILE).read_text(encoding="utf-8").splitlines():
        edge = json.loads(line)
        if "click_count" in edge:
            first = f"{kc.UNIT_PREFIX}{int(edge['source_id'])}"
            second = f"{kc.UNIT_PREFIX}{int(edge['target_id'])}"
            kind, weight = "link", float(edge["click_count"])
        else:
            first, second = edge["source"], edge["target"]
            kind, weight = edge["type"], 1.0
        links[first].append((second, kind, weight))
        links[second].append((first, kind, weight))
    nodes = directory / ix.NODES_FILE
    if not nodes.is_file():
        return Graph(links, set(links))
    lines = nodes.read_text(encoding="utf-8").splitlines()
    return Graph(links, {json.loads(line)["node_id"] for line in lines})


class DenseRetriever:
    """Nearest chunks of a collection; the score is `1 - cosine distance`."""

    def __init__(self, collection, embedder, count_tokens, max_tokens: int):
        self.collection = collection
        self.embedder = embedder
        self.count_tokens = count_tokens
        self.max_tokens = max_tokens

    def search(
        self, text: str, where: dict | None, k: int, min_score: float | None
    ) -> tuple[str, list[tuple[str, float]]]:
        """(status, [(chunk id, score)]) best first; ties by chunk id."""
        if not text:
            return EMPTY_QUERY, []
        if self.count_tokens(text) > self.max_tokens:
            return QUERY_TOO_LONG, []
        total = self.collection.count()
        if total == 0:
            return OK, []
        vector = self.embedder.embed_queries([text])[0]
        found = self.collection.query(
            query_embeddings=[vector.tolist()],
            n_results=min(k, total),
            where=where,
            include=["distances"],
        )
        pairs = [
            (chunk_id, 1.0 - float(distance))
            for chunk_id, distance in zip(
                found["ids"][0], found["distances"][0], strict=True
            )
        ]
        if min_score is not None:
            pairs = [pair for pair in pairs if pair[1] >= min_score]
        return OK, sorted(pairs, key=lambda pair: (-pair[1], pair[0]))


_SEARCH = """
SELECT c.chunk_id, -bm25(tokens_fts) AS score
FROM tokens_fts CROSS JOIN chunks AS c ON c.rowid = tokens_fts.rowid
WHERE tokens_fts MATCH ?{where}
ORDER BY score DESC, c.chunk_id
LIMIT ?
"""


class FtsKeyword:
    """BM25 over the FTS5 index; the file is opened read-only."""

    def __init__(self, path: Path):
        self.db = sqlite3.connect(
            f"{path.resolve().as_uri()}?mode=ro", uri=True, check_same_thread=False
        )

    def search(
        self, terms: tuple, filters: dict[str, list], k: int, min_score: float | None
    ) -> tuple[str, list[tuple[str, float]]]:
        if not terms:
            return NO_TERMS, []
        # Terms are `\w+` words, so a quoted term cannot hold a quote.
        values = [" OR ".join(f'"{term}"' for term in terms)]
        clauses = ""
        for key, allowed in sorted(filters.items()):
            clauses += f" AND c.{key} IN ({', '.join('?' * len(allowed))})"
            values += allowed
        values.append(k)
        rows = self.db.execute(_SEARCH.format(where=clauses), values).fetchall()
        pairs = [(chunk_id, float(score)) for chunk_id, score in rows]
        if min_score is not None:
            pairs = [pair for pair in pairs if pair[1] >= min_score]
        return OK, pairs

    def close(self) -> None:
        self.db.close()


# --- the store of a build -----------------------------------------------------

_CACHE: dict[tuple, Store] = {}


@dataclass
class Store:
    corpus_id: str
    record: dict
    collection: object
    dense: DenseRetriever
    keyword: FtsKeyword
    graph: Graph
    glossary: list
    unit_ids: set
    # The extra dense retrievers by embedder slug, and the records they come from.
    extra: dict = field(default_factory=dict)
    extra_records: dict = field(default_factory=dict)


def read_record(corpus_id: str, corpus_dir: Path) -> dict:
    record = ix.read_manifest(corpus_id, corpus_dir).get(ix.RECORD_KEY)
    if not record:
        raise ValueError(f"{corpus_id}: no build record: run the index build")
    return record


def extra_record(
    corpus_id: str, corpus_dir: Path, slug: str, record: dict, names=None
) -> dict:
    """The record of the extra dense collection of this build: the one in the
    manifest, or with the collection `names` of a designation the one kept in the
    build folder."""
    if slug not in ix.EXTRA_EMBEDDERS.get(corpus_id, ()):
        raise ValueError(f"{corpus_id} has no extra embedder {slug!r}")
    profile = ix.PROFILES[slug]
    if names is None:
        found = ix.record_of(ix.read_manifest(corpus_id, corpus_dir), profile)
    else:
        scope = ix.scope_id(corpus_id, profile)
        ids = [n.removeprefix(f"{scope}_") for n in names if n.startswith(f"{scope}_")]
        found = ix.read_build_record(corpus_dir.parent, scope, ids[0]) if ids else None
    if not found:
        raise ValueError(f"no {slug} collection is recorded: build it first")
    if found["primary_build_id"] != record["build_id"]:
        raise ValueError(f"the {slug} collection was built from another primary build")
    return found


def _dense(client, record: dict, profile: ix.Profile, model_dir) -> DenseRetriever:
    folder = model_dir or ix.default_model_dir(profile)
    hashes = ix.profile_hashes(profile, folder)
    if any(record["model"].get(key) != hashes[key] for key in ix.PINNED):
        raise ValueError(f"{profile.slug} model files differ from the build record")
    return DenseRetriever(
        ix.open_collection(client, record["collection"]),
        ix.Embedder(folder, profile),
        ix.token_counter(folder),
        profile.max_tokens,
    )


def _open(corpus_id, corpus_dir: Path, model_dir, record: dict, extras: dict) -> Store:
    ai_dir = corpus_dir.parent
    if not ix.chroma_dir(ai_dir).is_dir():
        raise FileNotFoundError("the vector store folder is missing: run the build")
    client = ix.open_client(ai_dir)
    dense = _dense(client, record, ix.MINILM, model_dir)
    folder = ix.build_dir(ai_dir, corpus_id, record["build_id"])
    keyword_file = folder / ix.KEYWORD_FILE
    if ix.stored_problems(ai_dir, record, client, True):
        raise ValueError("the stored indexes differ from the build record")
    graph = read_graph(folder / "graph")
    glossary: list = []
    if corpus_id == CURATED_ID:
        page = dense.collection.get(where={"kind": "glossary"}, include=["documents"])
        glossary = glossary_entries(page["documents"])
    return Store(
        corpus_id,
        record,
        dense.collection,
        dense,
        FtsKeyword(keyword_file),
        graph,
        glossary,
        graph.unit_ids if corpus_id == CURATED_ID else set(),
        {
            slug: _dense(client, found, ix.PROFILES[slug], None)
            for slug, found in extras.items()
        },
        dict(extras),
    )


def load(
    corpus_id: str, corpus_dir: Path, model_dir, build: str, embedders: tuple = ()
) -> Store:
    """The store of a kept build; `embedders` names the extra collections."""
    record = ix.read_build_record(corpus_dir.parent, corpus_id, build)
    if record is None:
        raise ValueError(f"build {build} of {corpus_id} is not kept: build it again")
    key = (corpus_id, str(corpus_dir), str(model_dir), build, tuple(embedders))
    if key not in _CACHE:
        extras = {
            slug: extra_record(corpus_id, corpus_dir, slug, record)
            for slug in embedders
        }
        _CACHE[key] = _open(corpus_id, corpus_dir, model_dir, record, extras)
    return _CACHE[key]


def load_designated(
    corpus_id: str, corpus_dir: Path, model_dir, embedders: tuple = ()
) -> tuple[Store, dict]:
    """The store of the designated build, after an integrity check at first open.
    It may differ from the recorded build; its build folder is read."""
    event = ix.designated_event(corpus_dir.parent, corpus_id)
    if event is None:
        raise ValueError(f"no build of {corpus_id} is designated: run the gate")
    key = (
        "designated",
        corpus_id,
        str(corpus_dir),
        str(model_dir),
        event["event_hash"],
        tuple(embedders),
    )
    if key not in _CACHE:
        build = event["build_id"]
        record = ix.read_build_record(corpus_dir.parent, corpus_id, build)
        if build == read_record(corpus_id, corpus_dir)["build_id"]:
            report = ix.check_integrity(corpus_id, corpus_dir, model_dir)
        else:
            report = ix.check_kept(corpus_id, corpus_dir, model_dir, build)
        if not report.ok:
            problems = "; ".join(report.problems[:3])
            raise ValueError(f"integrity check failed: {problems}")
        extras = {
            slug: extra_record(
                corpus_id, corpus_dir, slug, record, event.get("dense_extra", [])
            )
            for slug in embedders
        }
        _CACHE[key] = _open(corpus_id, corpus_dir, model_dir, record, extras)
    return _CACHE[key], event


# --- retrieval ----------------------------------------------------------------


def extra_name(slug: str) -> str:
    """The name of an extra dense retriever in ranks, scores and results."""
    return f"{DENSE}:{slug}"


@dataclass
class Searched:
    """What the retrievers returned for one query."""

    processed: ProcessedQuery
    where: dict | None
    # retriever name -> (status, [(chunk id, score)])
    found: dict


def search_all(
    store: Store, query: str, filters: dict, config: RetrievalConfig
) -> Searched:
    processed = process_query(
        query, store.unit_ids, store.glossary, config.expansion_terms_max
    )
    where = to_where(filters)
    found = {
        DENSE: store.dense.search(
            processed.text, where, config.dense_k, config.dense_min_score
        ),
        KEYWORD: store.keyword.search(
            processed.terms, filters, config.keyword_k, config.keyword_min_score
        ),
    }
    for slug in config.embedders:
        if slug not in store.extra:
            raise ValueError(f"the store was opened without the {slug} collection")
        found[extra_name(slug)] = store.extra[slug].search(
            processed.text,
            where,
            config.dense_k,
            (config.extra_min_scores or {}).get(slug),
        )
    return Searched(processed, where, found)


def _related_hits(store: Store, direct, where, limit: int) -> list[Hit]:
    seeds = list(dict.fromkeys(hit.citation.unit_id for hit in direct))
    related: list[Hit] = []
    for unit_id, seed, kind, weight in store.graph.neighbours(seeds, set(seeds)):
        if len(related) >= limit:
            break
        unit = {"unit_id": unit_id}
        page = store.collection.get(
            where={"$and": [unit, where]} if where else unit,
            include=["documents", "metadatas"],
        )
        rows = sorted(
            zip(page["ids"], page["documents"], page["metadatas"], strict=True),
            key=lambda row: (int(row[2]["piece"]), row[0]),
        )
        if not rows:
            continue
        chunk_id, text, meta = rows[0]
        related.append(
            Hit(
                chunk_id,
                text,
                citation_from(chunk_id, meta),
                RELATED,
                int(meta["piece"]),
                via_unit=seed,
                link_type=kind,
                link_weight=weight,
            )
        )
    return related


def serve(
    store: Store, searched: Searched, config: RetrievalConfig
) -> tuple[list[Hit], list[Hit], str]:
    """The direct hits, the related hits and the graph status.

    A result is served only when every retriever that ran found something; one
    that ran and found nothing means no match. A retriever that did not run (an
    empty query, a query over the model limit) does not count.
    """
    if any(status == OK and not hits for status, hits in searched.found.values()):
        return [], [], "no_seeds"
    fused = fuse(
        {name: [c for c, _ in hits] for name, (_, hits) in searched.found.items()},
        config.rrf_constant,
        config.final_k,
    )
    scores = {name: dict(hits) for name, (_, hits) in searched.found.items()}
    rows = ix.collection_rows(store.collection, [c for c, _, _ in fused])
    direct = []
    for chunk_id, fused_score, ranks in fused:
        text, meta = rows[chunk_id]
        direct.append(
            Hit(
                chunk_id,
                text,
                citation_from(chunk_id, meta),
                DIRECT,
                int(meta["piece"]),
                fused_score,
                ranks,
                {n: scores[n][chunk_id] for n in ranks},
            )
        )
    status = "disabled" if config.related_max == 0 else "no_seeds"
    related: list[Hit] = []
    if direct and config.related_max:
        status = OK
        related = _related_hits(store, direct, searched.where, config.related_max)
    return direct, related, status


def retrieve(
    query: str,
    *,
    corpus: str = CURATED_ID,
    build_id: str | None = None,
    filters: dict | None = None,
    config: RetrievalConfig | None = None,
    production: bool = False,
    corpus_dir: Path | None = None,
    model_dir: Path | None = None,
) -> Result:
    """Cited chunks for `query`. Without a build id, the designated build is used."""
    corpus_dir = corpus_dir or kc.CORPUS_DIR
    model_dir = model_dir or ix.DEFAULT_MODEL_DIR
    normalised = normalise_filters(filters, corpus)
    if production:
        if read_record(corpus, corpus_dir)["mode"] == kc.MODE:
            raise ValueError(f"{corpus} is a development corpus: refused in production")
        if build_id is not None:
            raise ValueError("production uses the designated build, not a build id")
    if build_id is None:
        event = ix.designated_event(corpus_dir.parent, corpus)
        if event is None:
            raise ValueError(f"no build of {corpus} is designated: run the gate")
        config = config or RetrievalConfig.from_dict(event["config"])
        store, _ = load_designated(corpus, corpus_dir, model_dir, config.embedders)
    else:
        config = config or RetrievalConfig()
        store = load(corpus, corpus_dir, model_dir, build_id, config.embedders)
    searched = search_all(store, query, normalised, config)
    direct, related, graph_status = serve(store, searched, config)
    hits = direct + related
    blocks = build_blocks(hits)
    retrievers = {
        name: {"status": status, "hits": len(found)}
        for name, (status, found) in searched.found.items()
    }
    retrievers[GRAPH] = {"status": graph_status, "hits": len(related)}
    return Result(
        query=query,
        processed=searched.processed.as_dict(),
        filters=normalised,
        corpus=corpus,
        mode=store.record["mode"],
        build_id=store.record["build_id"],
        collection=store.record["collection"],
        status=OK if direct else NO_MATCH,
        retrievers=retrievers,
        config=config.as_dict(),
        hits=hits,
        blocks=blocks,
        context=render(blocks),
    )
