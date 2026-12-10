"""Quality of the knowledge search: freshness, questions, evaluation, thresholds,
acceptance and the findings file.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: December 2026

A positive question names the unit that answers it; a negative question is one the
corpus cannot answer. Only approved questions are evaluated. The score thresholds
of all retrievers are searched together on the tuning questions; values of the owner
in `owner_settings.json` are kept as they are. The holdout is read once per build,
set of holdout questions and config; a changed config allows one more read, and the
gate shows every read. A build is designated only when it passes the gate and the
owner approves. The retrieval values of a config version are in
`ai/knowledge_quality/config/<corpus>/` and are never edited. The command is
`ai.knowledge.run`. Library only.
"""

from __future__ import annotations

import math
import re
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import yaml

from ai.knowledge import corpus as kc
from ai.knowledge import index as ix
from ai.knowledge import search as sr

# --- freshness ----------------------------------------------------------------


@dataclass
class Freshness:
    corpus_id: str
    checked: int = 0
    stale: list[dict] = field(default_factory=list)
    snapshot: str | None = None


def freshness(corpus_id: str, corpus_dir: Path, root: Path = kc.ROOT) -> Freshness:
    """Units built from a source that changed since. The sources are read again with
    the unit builder. Wikipedia has no source to compare: only its snapshot."""
    result = Freshness(corpus_id)
    if corpus_id != kc.CURATED_ID:
        result.snapshot = ix.read_manifest(corpus_id, corpus_dir).get("snapshot")
        return result
    current = {unit["unit_id"]: unit["sources"] for unit in kc.derived_units(root)}
    for unit in kc.scan_units(corpus_dir):
        if unit.kind not in kc.DERIVED_KINDS:
            continue
        result.checked += 1
        if current.get(unit.unit_id) != unit.header["source"]:
            result.stale.append(
                {"unit_id": unit.unit_id, "source": unit.header["source"][0]["path"]}
            )
    return result


# --- questions ----------------------------------------------------------------

CLASSES = (
    "identifier_lookup",
    "definitional_wording",
    "glossary_term",
    "cross_reference",
)
NEGATIVE = "negative"
TUNE = "tune"
HOLDOUT = "holdout"
BASE = "base"
_QUESTION_ID = re.compile(r"^q[0-9]{3,}$")


def questions_path(ai_dir: Path, corpus_id: str) -> Path:
    return ai_dir / "knowledge_quality" / "questions" / f"{corpus_id}.yml"


@dataclass
class Question:
    id: str
    text: str
    cls: str
    kind: str | None
    expected_unit_id: str | None
    approval: dict = field(default_factory=dict)
    cohort: str = BASE
    # Set by the loader when the file has a holdout cohort this question is not in.
    tune_only: bool = False

    @property
    def content_hash(self) -> str:
        parts = [
            self.id,
            self.text,
            self.cls,
            self.kind or "",
            self.expected_unit_id or "",
        ]
        return kc.sha256_text("\t".join(parts))

    @property
    def status(self) -> str:
        """pending, approved, or stale (approved, but the question changed since)."""
        if self.approval.get("status") != "approved":
            return "pending"
        if self.approval.get("approved_hash") != self.content_hash:
            return "stale"
        return "approved"

    @property
    def split(self) -> str:
        """Holdout when the hash of the id modulo 3 is 2, so the split of a question
        does not move when questions are added."""
        if self.tune_only:
            return TUNE
        return HOLDOUT if int(kc.sha256_text(self.id)[:8], 16) % 3 == 2 else TUNE


@dataclass
class QuestionSet:
    corpus_id: str
    version: int
    questions: list[Question]
    holdout_cohort: str | None = None

    def approved(self) -> list[Question]:
        return [q for q in self.questions if q.status == "approved"]

    def of_split(self, split: str) -> list[Question]:
        if split == BASE:
            return [q for q in self.approved() if q.cohort == BASE]
        return [q for q in self.approved() if q.split == split]

    @staticmethod
    def _hash(questions) -> str:
        rows = sorted(f"{q.id}\t{q.content_hash}" for q in questions)
        return kc.sha256_text("\n".join(rows))

    @property
    def holdout_hash(self) -> str:
        return self._hash(self.of_split(HOLDOUT))

    @property
    def set_hash(self) -> str:
        return self._hash(self.approved())


def load_questions(
    path: Path,
    unit_ids: set[str] | None = None,
    *,
    classes: tuple[str, ...] = CLASSES,
    kinds=None,
) -> QuestionSet:
    """The question set of a file. `classes` and `kinds` default to the ones of the
    knowledge corpus; another question file (tool choice) passes its own."""
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    cohort = data.get("holdout_cohort")
    if kinds is None:
        kinds = kc.KIND_DIRS if data["corpus"] == kc.CURATED_ID else (kc.ARTICLE_KIND,)
    questions, seen = [], set()
    for row in data.get("questions", []):
        question = Question(
            id=str(row["id"]),
            text=str(row["text"]),
            cls=str(row["class"]),
            kind=row.get("kind"),
            expected_unit_id=row.get("expected_unit_id"),
            approval=row.get("approval") or {},
            cohort=str(row.get("cohort", BASE)),
        )
        question.tune_only = bool(cohort) and question.cohort != cohort
        where = question.id
        if where in seen:
            raise ValueError(f"{where}: appears twice")
        seen.add(where)
        if not _QUESTION_ID.match(where) or not question.text.strip():
            raise ValueError(f"{where}: bad id or empty text")
        if question.cls == NEGATIVE:
            if question.kind or question.expected_unit_id:
                raise ValueError(f"{where}: a negative question names no unit or kind")
        elif question.cls not in classes:
            raise ValueError(f"{where}: unknown class {question.cls!r}")
        elif question.kind not in kinds or not question.expected_unit_id:
            raise ValueError(f"{where}: a positive question needs a kind and a unit")
        elif unit_ids is not None and question.expected_unit_id not in unit_ids:
            raise ValueError(f"{where}: unit {question.expected_unit_id} not found")
        questions.append(question)
    return QuestionSet(data["corpus"], int(data["version"]), questions, cohort)


def save_questions(path: Path, question_set: QuestionSet) -> None:
    rows = []
    for q in question_set.questions:
        row = {
            "id": q.id,
            "class": q.cls,
            "kind": q.kind,
            "expected_unit_id": q.expected_unit_id,
            "text": q.text,
            "approval": q.approval,
        }
        if q.cohort != BASE:
            row["cohort"] = q.cohort
        rows.append(row)
    data = {
        "corpus": question_set.corpus_id,
        "version": question_set.version,
        "questions": rows,
    }
    if question_set.holdout_cohort:
        data["holdout_cohort"] = question_set.holdout_cohort
    text = yaml.safe_dump(data, sort_keys=False, allow_unicode=True, width=100)
    kc.write_text(path, text)


def approve_questions(question_set: QuestionSet, approver: str) -> list[Question]:
    """Approve every question that waits; the set version rises."""
    chosen = [q for q in question_set.questions if q.status != "approved"]
    for question in chosen:
        question.approval = {
            "status": "approved",
            "approver": approver,
            "approved_at": kc.today(),
            "approved_hash": question.content_hash,
        }
    if chosen:
        question_set.version += 1
    return chosen


# --- evaluation ---------------------------------------------------------------

HYBRID = "hybrid"
HYBRID_GRAPH = "hybrid_graph"
TOP = 5


def units_in_order(chunk_ids) -> list[str]:
    return list(dict.fromkeys(c.rsplit("#", 1)[0] for c in chunk_ids))


@dataclass
class Outcome:
    question_id: str
    cls: str
    kind: str | None
    expected_unit_id: str | None
    split: str
    # Rank of the expected unit in the served list of each type (None: not served).
    ranks: dict = field(default_factory=dict)
    served: dict = field(default_factory=dict)
    # A negative question: True when the type serves nothing.
    no_match: dict = field(default_factory=dict)
    # Best score of the expected unit, and of any chunk, per retriever.
    expected_score: dict = field(default_factory=dict)
    top_score: dict = field(default_factory=dict)
    cohort: str = BASE


def evaluate_question(
    store: sr.Store, question: Question, config: sr.RetrievalConfig
) -> Outcome:
    """Each retriever (its first `final_k` chunks), the fused list and the fused
    list with the related units, as ordered lists of units."""
    searched = sr.search_all(store, question.text, {}, config)
    direct, related, _ = sr.serve(store, searched, config)
    expected = question.expected_unit_id
    found = {name: hits for name, (_, hits) in searched.found.items()}
    served = {
        name: units_in_order(c for c, _ in hits[: config.final_k])
        for name, hits in found.items()
    }
    hybrid = units_in_order(hit.chunk_id for hit in direct)
    served[HYBRID] = hybrid
    served[HYBRID_GRAPH] = hybrid + [
        unit
        for unit in units_in_order(h.chunk_id for h in related)
        if unit not in hybrid
    ]
    return Outcome(
        question_id=question.id,
        cls=question.cls,
        kind=question.kind,
        expected_unit_id=expected,
        split=question.split,
        ranks={
            mode: units.index(expected) + 1 if expected in units else None
            for mode, units in served.items()
        },
        served={mode: units[:8] for mode, units in served.items()},
        no_match={mode: not units for mode, units in served.items()},
        expected_score={
            name: max(
                (s for c, s in hits if c.rsplit("#", 1)[0] == expected), default=None
            )
            for name, hits in found.items()
        },
        top_score={
            name: max((s for _, s in hits), default=None)
            for name, hits in found.items()
        },
        cohort=question.cohort,
    )


def evaluate(store, questions, config) -> list[Outcome]:
    outcomes = []
    for number, question in enumerate(questions, 1):
        outcomes.append(evaluate_question(store, question, config))
        if number % 10 == 0:
            kc.show(f"  [questions] {number}/{len(questions)}")
    return outcomes


def metrics(outcomes: list[Outcome], mode: str) -> dict:
    """Counts for one type; the rates are computed where they are shown."""
    positive = [o for o in outcomes if o.expected_unit_id]
    negative = [o for o in outcomes if not o.expected_unit_id]
    ranks = [o.ranks[mode] for o in positive]
    return {
        "positive": len(positive),
        "recall_1": sum(1 for r in ranks if r == 1),
        "recall_5": sum(1 for r in ranks if r is not None and r <= TOP),
        "recall_context": sum(1 for r in ranks if r is not None),
        "mrr_sum": sum(1 / r for r in ranks if r),
        "ndcg_5_sum": sum(1 / math.log2(r + 1) for r in ranks if r and r <= TOP),
        "negative": len(negative),
        "no_match": sum(1 for o in negative if o.no_match[mode]),
    }


def grouped(outcomes: list[Outcome]) -> dict:
    """Metrics for all questions, per unit kind and per class, for every type."""
    groups: dict[str, list[Outcome]] = {"all": outcomes}
    for outcome in outcomes:
        if outcome.expected_unit_id:
            groups.setdefault(f"kind:{outcome.kind}", []).append(outcome)
        groups.setdefault(f"class:{outcome.cls}", []).append(outcome)
    modes = list(outcomes[0].ranks) if outcomes else []
    return {
        name: {mode: metrics(items, mode) for mode in modes}
        for name, items in sorted(groups.items())
    }


def run_record(store, corpus_id, split, outcomes, question_set, config, version):
    """The stored record of an evaluation run; it holds every outcome."""
    record = store.record
    now = datetime.now(UTC)
    return {
        "run_id": f"{corpus_id}-{split}-{now.strftime('%Y%m%dT%H%M%SZ')}",
        "created": now.isoformat(timespec="seconds"),
        "corpus_id": corpus_id,
        "split": split,
        "build_id": record["build_id"],
        "collection": record["collection"],
        "corpus_version": record["corpus_version"],
        "corpus_fingerprint": record["corpus_fingerprint"],
        "model": record["model"],
        "chunk_count": record["chunk_count"],
        "config": config.as_dict(),
        "config_version": version,
        "question_set": {
            "version": question_set.version,
            "hash": question_set.set_hash,
            "holdout_hash": question_set.holdout_hash,
            "questions": len(outcomes),
        },
        "extra_collections": {
            slug: found["collection"] for slug, found in store.extra_records.items()
        },
        "metrics": grouped(outcomes),
        "outcomes": [asdict(o) for o in outcomes],
    }


# --- thresholds and config versions -------------------------------------------

RETENTION = 0.95
MIN_RETENTION = 0.85
NEGATIVE_TARGET = 4 / 5
SEARCH_TARGET = 0.85
FIELDS = {sr.DENSE: "dense_min_score", sr.KEYWORD: "keyword_min_score"}
_VERSION_FILE = re.compile(r"^retrieval_config_v([0-9]{3})\.json$")
OWNER_SETTINGS = "owner_settings.json"


def _lowest(value: float) -> float:
    """`value` rounded down to 4 places, so float noise cannot push a hit under."""
    return math.floor(round(value * 10**4, 6)) / 10**4


def _just_above(value: float) -> float:
    """The lowest 4-place threshold above `value`: it turns `value` into a miss."""
    return (math.floor(round(value * 10**4, 6)) + 1) / 10**4


def threshold_for(scores: list[float], retention: float = RETENTION) -> float | None:
    """The highest score that keeps `retention` of the scores."""
    if not scores:
        return None
    ordered = sorted(scores, reverse=True)
    return _lowest(ordered[math.ceil(retention * len(ordered)) - 1])


@dataclass
class Joint:
    """The thresholds chosen together, the positive questions that stay in the top 5
    (`hits`, against `base_hits` without thresholds) and the negative questions that
    end in `no_match`."""

    values: dict
    hits: int
    base_hits: int
    stopped: int
    failed: bool


def search_thresholds(
    positive: list[Outcome],
    negative: list[Outcome],
    names: list[str],
    fixed: dict[str, float],
    floor: float = MIN_RETENTION,
    target: float = SEARCH_TARGET,
    minimum: int | None = None,
) -> Joint:
    """One threshold per retriever, so that the hybrid list keeps as many hits as
    possible while `target` of the negative questions end in `no_match`.

    A hybrid list is withheld when fewer than `minimum` retrievers (None = all) have
    a candidate above their threshold, the rule of `serve`, so the thresholds are
    chosen together. Start: each at the lowest best
    score seen; then raise, one retriever at a time, the step that stops most
    negatives per hit lost, until the target is met; then lower each again while the
    target holds and a hit comes back. `fixed` holds values of the owner. `failed`
    when the hits that stay are under `floor` of the hits without thresholds.
    """
    top = {
        n: (
            [o.top_score.get(n) for o in positive],
            [o.top_score.get(n) for o in negative],
        )
        for n in names
    }
    hits = [
        o.ranks.get(HYBRID_GRAPH) is not None and o.ranks[HYBRID_GRAPH] <= TOP
        for o in positive
    ]
    base_hits = sum(hits)
    need = math.ceil(round(target * len(negative), 9))

    def lost(scores, limits):
        # True for each question whose hybrid list is withheld.
        rows = range(len(next(iter(scores.values()))))
        return [
            sr.withheld(
                sum(s[i] is not None and s[i] >= limits[n] for n, s in scores.items()),
                len(scores),
                minimum,
            )
            for i in rows
        ]

    def effect(limits):
        out_p = lost({n: top[n][0] for n in names}, limits)
        out_n = lost({n: top[n][1] for n in names}, limits)
        kept = sum(1 for hit, gone in zip(hits, out_p, strict=True) if hit and not gone)
        return kept, sum(out_n)

    seen = {
        n: sorted({s for s in top[n][0] + top[n][1] if s is not None}) for n in names
    }
    start = {n: _lowest(seen[n][0]) if seen[n] else -math.inf for n in names}
    steps = {n: [_just_above(s) for s in seen[n]] for n in names if n not in fixed}
    limits = {n: fixed.get(n, start[n]) for n in names}
    kept, stopped = effect(limits)
    while stopped < need:
        best = None
        for n, options in steps.items():
            for value in options:
                if value <= limits[n]:
                    continue
                kept2, stopped2 = effect({**limits, n: value})
                gain = stopped2 - stopped
                if gain > 0:
                    key = (gain / (kept - kept2 + 1), -value)
                    if best is None or key > best[0]:
                        best = (key, n, value)
        if best is None:
            break
        _, n, value = best
        limits[n] = value
        kept, stopped = effect(limits)
    improved = True
    while improved:
        improved = False
        for n, options in steps.items():
            for value in [start[n]] + [v for v in options if v < limits[n]]:
                kept2, stopped2 = effect({**limits, n: value})
                if stopped2 >= need and kept2 > kept:
                    limits[n], kept, stopped, improved = value, kept2, stopped2, True
    failed = stopped < need or kept < floor * base_hits
    values = {n: (None if limits[n] == -math.inf else limits[n]) for n in names}
    return Joint(values, kept, base_hits, stopped, failed)


def establish(
    outcomes: list[Outcome],
    overrides: dict | None = None,
    floor: float = MIN_RETENTION,
    minimum: int | None = None,
) -> dict:
    """For each retriever: the threshold, the hits it keeps and the negatives it
    stops. With negative questions the thresholds are searched together under the
    serve rule `minimum`; the retention rule is used, with a conflict, only when the
    search fails. A value of the owner in `overrides` is used as it is."""
    overrides = overrides or {}
    positive = [o for o in outcomes if o.expected_unit_id]
    negative = [o for o in outcomes if not o.expected_unit_id]
    names = [sr.DENSE, sr.KEYWORD]
    for outcome in outcomes:
        names += [n for n in outcome.expected_score if n not in names]
    fixed = {n: round(overrides[n], 4) for n in names if overrides.get(n) is not None}
    joint = hybrid = None
    if negative:
        joint = search_thresholds(
            positive, negative, names, fixed, floor, minimum=minimum
        )
        hybrid = {
            "hits": joint.hits,
            "hits_without_thresholds": joint.base_hits,
            "negatives_no_match": joint.stopped,
        }
    result = {}
    for name in names:
        scores = [
            o.expected_score[name]
            for o in positive
            if o.expected_score[name] is not None
        ]
        computed = threshold_for(scores)
        value, set_by = computed, "rule"
        if name in fixed:
            value, set_by = fixed[name], "owner"
        elif joint is not None and not joint.failed:
            value, set_by = joint.values[name], "search"
        stopped = sum(
            1
            for o in negative
            if o.top_score[name] is None
            or (value is not None and o.top_score[name] < value)
        )
        result[name] = {
            "threshold": value,
            "computed_threshold": computed,
            "set_by": set_by,
            "expected_hits": len(scores),
            "hits_kept": sum(1 for s in scores if value is None or s >= value),
            "negatives": len(negative),
            "negatives_no_match": stopped,
            "negative_rate": stopped / len(negative) if negative else None,
            "conflict": joint is not None and joint.failed and name not in fixed,
            "hybrid": hybrid,
        }
    return result


def config_dir(ai_dir: Path, corpus_id: str) -> Path:
    return ai_dir / "knowledge_quality" / "config" / corpus_id


def versions(ai_dir: Path, corpus_id: str) -> list[int]:
    folder = config_dir(ai_dir, corpus_id)
    found = [_VERSION_FILE.match(p.name) for p in folder.glob("*.json")]
    return sorted(int(m.group(1)) for m in found if m)


def read_version(ai_dir: Path, corpus_id: str, number: int) -> dict:
    return kc.read_json(
        config_dir(ai_dir, corpus_id) / f"retrieval_config_v{number:03d}.json"
    )


def latest_config(
    ai_dir: Path, corpus_id: str
) -> tuple[int | None, sr.RetrievalConfig]:
    """The newest config version (or the defaults), with the retrievers of today."""
    found = versions(ai_dir, corpus_id)
    config = sr.RetrievalConfig()
    if found:
        data = read_version(ai_dir, corpus_id, found[-1])
        config = sr.RetrievalConfig.from_dict(data["config"])
    embedders = ix.EXTRA_EMBEDDERS.get(corpus_id, ())
    scores = {
        k: v for k, v in (config.extra_min_scores or {}).items() if k in embedders
    }
    changes = {"embedders": embedders, "extra_min_scores": scores or None}
    return (
        found[-1] if found else None,
        sr.RetrievalConfig.from_dict({**config.as_dict(), **changes}),
    )


def same_config(first: dict, second: dict) -> bool:
    """True when two stored configs give the same results (an old config without a
    newer field reads that field at its default)."""
    return (
        sr.RetrievalConfig.from_dict(first).as_dict()
        == sr.RetrievalConfig.from_dict(second).as_dict()
    )


def owner_settings(ai_dir: Path, corpus_id: str) -> dict:
    """The owner's fixed values: `min_found_retrievers` and `thresholds` (retriever
    name -> score); an empty dict when the file does not exist."""
    return kc.read_json(config_dir(ai_dir, corpus_id) / OWNER_SETTINGS) or {}


def write_version(ai_dir, corpus_id, base, found: dict, meta: dict) -> int:
    """Write the next config version: `base` with the established thresholds. A
    config equal to the newest version writes nothing and returns that version."""
    values = {FIELDS[name]: found[name]["threshold"] for name in FIELDS}
    values["extra_min_scores"] = {
        name.split(":", 1)[1]: item["threshold"]
        for name, item in found.items()
        if name.startswith(f"{sr.DENSE}:") and item["threshold"] is not None
    } or None
    config = sr.RetrievalConfig.from_dict({**base.as_dict(), **values})
    existing = versions(ai_dir, corpus_id)
    if existing and same_config(
        read_version(ai_dir, corpus_id, existing[-1])["config"], config.as_dict()
    ):
        return existing[-1]
    number = (existing or [0])[-1] + 1
    kc.write_json(
        config_dir(ai_dir, corpus_id) / f"retrieval_config_v{number:03d}.json",
        {
            "version": number,
            "config": config.as_dict(),
            "retention": RETENTION,
            "min_retention": MIN_RETENTION,
            "negative_target": NEGATIVE_TARGET,
            "thresholds": found,
            **meta,
        },
    )
    return number


# --- stored runs --------------------------------------------------------------

CHECK_NAME = "latest_check.json"
ACCEPT_NAME = "latest_accept.json"


def runs_dir(ai_dir: Path, corpus_id: str) -> Path:
    return ai_dir / "knowledge_quality" / "runs" / corpus_id


def save_run(ai_dir: Path, record: dict) -> None:
    path = runs_dir(ai_dir, record["corpus_id"]) / f"{record['run_id']}.json"
    kc.write_json(path, record)


def load_run(ai_dir: Path, corpus_id: str, run_id: str) -> dict | None:
    return kc.read_json(runs_dir(ai_dir, corpus_id) / f"{run_id}.json")


def latest_run(
    ai_dir: Path, corpus_id: str, split: str, build_id: str | None = None
) -> dict | None:
    """The newest run of a split (of a build): the run id ends with a time stamp."""
    pattern = f"{corpus_id}-{split}-*.json"
    for path in sorted(runs_dir(ai_dir, corpus_id).glob(pattern), reverse=True):
        record = kc.read_json(path)
        if build_id is None or record["build_id"] == build_id:
            return record
    return None


def save_check(ai_dir: Path, corpus_id: str, integrity, fresh) -> None:
    kc.write_json(
        runs_dir(ai_dir, corpus_id) / CHECK_NAME,
        {
            "created": datetime.now(UTC).isoformat(timespec="seconds"),
            "corpus_id": corpus_id,
            "integrity": asdict(integrity),
            "freshness": asdict(fresh),
        },
    )


def read_runs(
    ai_dir: Path, corpus_id: str, build_id: str, holdout_hash: str
) -> list[dict]:
    """The recorded holdout reads of a build, oldest first, each with the config
    and config version of its stored run (an old read did not record them)."""
    out = []
    for entry in ix.holdout_reads(ai_dir, corpus_id, build_id, holdout_hash):
        run = load_run(ai_dir, corpus_id, entry["run_id"]) or {}
        version = entry.get("config_version", run.get("config_version"))
        out.append({**entry, "config_version": version, "config": run.get("config")})
    return out


def second_read_refused(reads: list[dict], config: sr.RetrievalConfig) -> str:
    """Why the holdout may not be read again with `config`; empty when it may."""
    if not reads:
        return ""
    if len(reads) >= MAX_HOLDOUT_READS:
        return f"it was read {len(reads)} time(s), at most {MAX_HOLDOUT_READS}"
    if any(
        r["config"] is None or same_config(r["config"], config.as_dict()) for r in reads
    ):
        return "it was read with this config, or its stored run is missing"
    return ""


def save_accept(ai_dir: Path, corpus_id: str, build_id: str, run_id: str, checks):
    """The checks of the last acceptance, passed or failed, for the findings."""
    kc.write_json(
        runs_dir(ai_dir, corpus_id) / ACCEPT_NAME,
        {
            "created": datetime.now(UTC).isoformat(timespec="seconds"),
            "build_id": build_id,
            "run_id": run_id,
            "checks": checks,
        },
    )


# --- acceptance ---------------------------------------------------------------

# Provisional values, as counts on a holdout of about 25 positive and 5 negative
# questions, scaled to the real holdout size.
POSITIVE_RATE = 23 / 25
NEGATIVE_RATE = 4 / 5
MAX_EXTRA_MISSES = 1
# A second read of a build's holdout is allowed only after a config change.
MAX_HOLDOUT_READS = 2


def misses(run: dict, mode: str = HYBRID_GRAPH) -> set[str]:
    """Positive questions whose unit is not in the top 5 of the served list."""
    return {
        o["question_id"]
        for o in run["outcomes"]
        if o["expected_unit_id"]
        and not (o["ranks"][mode] is not None and o["ranks"][mode] <= TOP)
    }


def decide(
    run: dict,
    previous_run: dict | None,
    integrity_problems: list[str],
    base_run: dict | None = None,
    baseline_runs: tuple = (),
    mode: str = HYBRID_GRAPH,
    reads: tuple = (),
) -> list[dict]:
    """The checks of the gate, judged on the holdout run for one type (hybrid with
    graph unless `mode` names another). `reads` are the recorded holdout reads of
    the build. A check with `passed` None does not apply."""
    checks = []

    def add(name: str, passed: bool | None, detail: str) -> None:
        checks.append({"check": name, "passed": passed, "detail": detail})

    total = run["metrics"]["all"][mode]
    # Rounded first, so 0.92 x 25 is 23.
    need = math.ceil(round(POSITIVE_RATE * total["positive"], 9))
    add(
        "positive questions in the top 5",
        total["recall_5"] >= need,
        f"{total['recall_5']} of {total['positive']} found, at least {need} needed",
    )
    need = math.ceil(round(NEGATIVE_RATE * total["negative"], 9))
    add(
        "negative questions answered no_match",
        total["no_match"] >= need,
        f"{total['no_match']} of {total['negative']} answered, at least {need} needed",
    )

    def added(name: str, current: dict, before: set | None, why: str) -> None:
        if before is None:
            add(name, None, f"not applicable: {why}")
            return
        extra = sorted(misses(current, mode) - before)
        add(
            name,
            len(extra) <= MAX_EXTRA_MISSES,
            f"{len(extra)} additional miss(es), at most {MAX_EXTRA_MISSES} allowed"
            + (f": {extra}" if extra else ""),
        )

    same = (
        previous_run is not None
        and previous_run["question_set"]["hash"] == run["question_set"]["hash"]
    )
    added(
        "additional misses against the previous build",
        run,
        misses(previous_run, mode) if same else None,
        "first designation or a changed question set",
    )
    if base_run is not None:
        add(
            "old questions: run with the config of the holdout run",
            same_config(base_run["config"], run["config"]),
            f"config version {base_run.get('config_version')} against "
            f"{run.get('config_version')}",
        )
        added(
            "old questions: additional misses against the designated build",
            base_run,
            (
                set().union(*(misses(r, mode) for r in baseline_runs))
                if baseline_runs
                else None
            ),
            "no designated build to compare with",
        )
    if reads:
        add(
            "holdout reads of this build",
            len(reads) <= MAX_HOLDOUT_READS,
            f"{len(reads)} read(s), at most {MAX_HOLDOUT_READS}: "
            + "; ".join(
                f"{r['run_id']} (config version {r.get('config_version')}, "
                f"{r.get('reason', 'first read')})"
                for r in reads
            ),
        )
    add(
        "integrity checks",
        not integrity_problems,
        "; ".join(integrity_problems[:3]) or "all pass",
    )
    return checks


# --- findings -----------------------------------------------------------------

METRIC_HEADERS = [
    "group",
    "type",
    "positive",
    "Recall@1",
    "Recall@5",
    "Recall@context",
    "MRR",
    "nDCG@5",
    "negatives no_match",
]


def findings_path(root: Path, corpus_id: str) -> Path:
    return root / "src" / "findings" / "knowledge_findings" / f"{corpus_id}_quality.md"


def table(headers: list[str], rows: list[list]) -> str:
    head = "| " + " | ".join(headers) + " |\n|" + "---|" * len(headers) + "\n"
    return head + "".join(
        "| " + " | ".join(str(c) for c in row) + " |\n" for row in rows
    )


MARKS = {True: "PASS", False: "FAIL", None: "n/a"}


def checks_table(checks: list[dict]) -> str:
    rows = [[c["check"], MARKS[c["passed"]], c["detail"]] for c in checks]
    return table(["check", "result", "detail"], rows)


def share(count: int, total: int) -> str:
    return f"{count}/{total} ({100 * count / total:.0f}%)" if total else "n/a"


def metric_rows(groups: dict, prefix: str | None) -> list[list]:
    rows = []
    for name, by_mode in groups.items():
        if (prefix is None and name != "all") or (
            prefix and not name.startswith(prefix)
        ):
            continue
        for mode, m in by_mode.items():
            n = m["positive"]
            rows.append(
                [
                    name.split(":", 1)[-1],
                    mode,
                    n,
                    share(m["recall_1"], n),
                    share(m["recall_5"], n),
                    share(m["recall_context"], n),
                    f"{m['mrr_sum'] / n:.3f}" if n else "n/a",
                    f"{m['ndcg_5_sum'] / n:.3f}" if n else "n/a",
                    share(m["no_match"], m["negative"]),
                ]
            )
    return rows


def run_section(run: dict | None, title: str) -> str:
    if run is None:
        return f"## {title}\n\nNo run recorded.\n\n"
    asked = run["question_set"]
    context = [
        ["run id", run["run_id"]],
        ["created", run["created"]],
        ["build id", run["build_id"]],
        ["collection", run["collection"]],
        ["retrieval config version", run["config_version"]],
        [
            "question set",
            (
                f"version {asked['version']}, {asked['questions']} questions, "
                f"hash {asked['hash'][:12]}"
            ),
        ],
        ["config", ", ".join(f"{k}={v}" for k, v in sorted(run["config"].items()))],
        ["extra dense collections", run.get("extra_collections") or "none"],
    ]
    out = f"## {title}\n\n### run context\n\n" + table(["item", "value"], context)
    for heading, prefix in (
        ("overall", None),
        ("per unit kind", "kind:"),
        ("per query class", "class:"),
    ):
        rows = metric_rows(run["metrics"], prefix)
        out += f"\n### {heading}\n\n" + table(METRIC_HEADERS, rows)
    flags = []
    for o in run["outcomes"]:
        got = o["served"][HYBRID_GRAPH]
        if o["expected_unit_id"] and (o["ranks"][HYBRID_GRAPH] or 99) > TOP:
            flags.append(
                [o["question_id"], "missed", o["expected_unit_id"], ", ".join(got[:3])]
            )
        if not o["expected_unit_id"] and got:
            flags.append(
                [o["question_id"], "negative answered", "", ", ".join(got[:3])]
            )
    headers = ["question", "flag", "expected unit", "served (first 3)"]
    out += "\n### flags\n\n" + (table(headers, flags) if flags else "None.\n")
    return out + "\n"


def render_findings(ai_dir: Path, corpus_id: str) -> str:
    out = f"# {corpus_id.upper()} RETRIEVAL QUALITY FINDINGS\n\n"
    out += (
        "_Auto-generated by `ai/knowledge`. The designation of a build belongs to "
        "the owner; a candidate that fails a check cannot be designated._\n\n"
    )
    check = kc.read_json(runs_dir(ai_dir, corpus_id) / CHECK_NAME)
    out += "## checks\n\n"
    if check is None:
        out += "No check recorded.\n\n"
    else:
        integrity, fresh = check["integrity"], check["freshness"]
        rows = [
            [
                "integrity",
                "PASS" if not integrity["problems"] else "FAIL",
                "; ".join(integrity["problems"]) or "all checks pass",
            ]
        ]
        for key in ("added", "removed", "changed"):
            rows.append(
                [
                    f"units {key} since designation",
                    len(integrity[key]),
                    ", ".join(integrity[key][:5]),
                ]
            )
        rows += [
            ["notes", len(integrity["notes"]), "; ".join(integrity["notes"])],
            ["derived units checked", fresh["checked"], ""],
            [
                "stale units",
                len(fresh["stale"]),
                ", ".join(s["unit_id"] for s in fresh["stale"][:8]),
            ],
            ["snapshot", "", fresh["snapshot"] or ""],
        ]
        out += f"_Check made: {check['created']}_\n\n"
        out += table(["check", "result", "details"], rows) + "\n"
    out += run_section(latest_run(ai_dir, corpus_id, TUNE), "tuning questions")
    out += "## thresholds\n\n"
    found = versions(ai_dir, corpus_id)
    if not found:
        out += "No retrieval config version written.\n\n"
    else:
        data = read_version(ai_dir, corpus_id, found[-1])
        rows = []
        for name, t in data["thresholds"].items():
            goals = f"{t['set_by']} (rule: {t['computed_threshold']})"
            if t["conflict"]:
                goals = "CONFLICT: the owner decides"
            rows.append(
                [
                    name,
                    t["threshold"],
                    share(t["hits_kept"], t["expected_hits"]),
                    share(t["negatives_no_match"], t["negatives"]),
                    goals,
                ]
            )
        minimum = data["config"].get("min_found_retrievers")
        out += f"Config version {data['version']}, tuning run "
        out += f"{data.get('tuning_run_id')}; served when at least "
        out += f"{minimum or 'all'} retriever(s) find something.\n\n"
        headers = [
            "retriever",
            "threshold",
            "expected hits kept",
            "negatives no_match",
            "set by",
        ]
        out += table(headers, rows) + "\n"
    out += run_section(latest_run(ai_dir, corpus_id, HOLDOUT), "holdout questions")
    out += "## acceptance\n\n"
    event = ix.designated_event(ai_dir, corpus_id)
    if event is None:
        out += "No build is designated.\n\n"
    else:
        out += (
            f"Designated: build {event['build_id']} on {event['designated_on']}, "
            f"approved by {event['approver']}, evaluation run "
            f"{event['evaluation_run_id']}, event {event['event_hash'][:12]}.\n\n"
        )
        out += checks_table(event["checks"]) + "\n"
    last = kc.read_json(runs_dir(ai_dir, corpus_id) / ACCEPT_NAME)
    out += "### last acceptance check\n\n"
    if last is None:
        out += "No acceptance check recorded.\n\n"
    else:
        out += (
            f"Build {last['build_id']}, holdout run {last['run_id']}, checked "
            f"{last['created']}.\n\n"
        )
        out += checks_table(last["checks"]) + "\n"
    out += (
        f"Rule: {HYBRID_GRAPH}, positive {POSITIVE_RATE:.2f}, negative "
        f"{NEGATIVE_RATE:.2f}, extra misses at most {MAX_EXTRA_MISSES}.\n"
    )
    return out


# --- the flow -----------------------------------------------------------------


def approver_name(args) -> str:
    name = (args.approver or "").strip()
    if not name and kc.is_interactive():
        name = kc.ask("Approver name: ")
    return name


def question_set(args) -> QuestionSet:
    path = questions_path(args.corpus_dir.parent, args.corpus)
    if not path.is_file():
        raise FileNotFoundError(f"{path} not found: there is no question set yet")
    unit_ids = None
    if args.corpus == kc.CURATED_ID:
        manifest = ix.read_manifest(args.corpus, args.corpus_dir)
        unit_ids = {unit["unit_id"] for unit in manifest["units"]}
    return load_questions(path, unit_ids)


def candidate(args, config: sr.RetrievalConfig) -> sr.Store:
    record = sr.read_record(args.corpus, args.corpus_dir)
    return sr.load(
        args.corpus,
        args.corpus_dir,
        args.model_dir,
        record["build_id"],
        config.embedders,
    )


def finish(args) -> None:
    ai_dir = args.corpus_dir.parent
    path = findings_path(args.root, args.corpus)
    kc.write_text(path, render_findings(ai_dir, args.corpus))
    print(f"Findings written: {path.relative_to(args.root).as_posix()}")


def step_check(args) -> int:
    report = ix.check_integrity(args.corpus, args.corpus_dir, args.model_dir, kc.show)
    fresh = freshness(args.corpus, args.corpus_dir, args.root)
    print(f"Integrity: {'PASS' if report.ok else 'FAIL'}")
    for problem in report.problems:
        print(f"  FAIL {problem}")
    for note in report.notes:
        print(f"  note: {note}")
    print(f"Freshness: {fresh.checked} unit(s) checked, {len(fresh.stale)} stale")
    for item in fresh.stale:
        print(f"  STALE {item['unit_id']}: {item['source']} changed")
    if kc.writing(args):
        save_check(args.corpus_dir.parent, args.corpus, report, fresh)
        finish(args)
    return 0 if report.ok else 1


def step_approve_questions(args) -> list[Question]:
    """Ask the owner to approve the waiting questions; returns what still waits."""
    asked = question_set(args)
    waiting = [q for q in asked.questions if q.status != "approved"]
    if not waiting:
        return []
    for q in waiting:
        print(f"  {q.id} [{q.cls}] {q.expected_unit_id or 'no unit'}: {q.text}")
    print(f"{len(waiting)} of {len(asked.questions)} question(s) wait for approval")
    name = approver_name(args)
    if not name or not kc.writing(args):
        return waiting
    chosen = approve_questions(asked, name)
    save_questions(questions_path(args.corpus_dir.parent, args.corpus), asked)
    print(f"Approved {len(chosen)} question(s); set version {asked.version}.")
    return []


def step_evaluate(args, split: str) -> int:
    ai_dir = args.corpus_dir.parent
    asked = question_set(args)
    chosen = asked.of_split(split)
    if not chosen:
        print(f"There is no approved {split} question.")
        return 1
    number, config = latest_config(ai_dir, args.corpus)
    store = candidate(args, config)
    build_id = store.record["build_id"]
    reason = "first read"
    if split == HOLDOUT:
        if args.dry_run:
            print("The holdout read is always recorded, so it cannot be a dry run.")
            return 1
        reads = read_runs(ai_dir, args.corpus, build_id, asked.holdout_hash)
        refused = second_read_refused(reads, config)
        if refused:
            print(f"The holdout of build {build_id} is not read again: {refused}.")
            return 1
        if reads:
            before = reads[-1]["config_version"]
            reason = f"config changed from version {before} to {number}"
        print(f"{len(chosen)} holdout question(s) will be read for build {build_id}.")
        print(
            f"The read is recorded ({reason}); a build has at most "
            f"{MAX_HOLDOUT_READS} reads, each with a changed config."
        )
        if not kc.writing(args):
            return 0
    outcomes = evaluate(store, chosen, config)
    record = run_record(store, args.corpus, split, outcomes, asked, config, number)
    print(f"Run {record['run_id']}: {len(outcomes)} question(s), config {number}")
    for row in metric_rows(record["metrics"], None):
        print("  " + " | ".join(str(cell) for cell in row[1:]))
    if split == HOLDOUT:
        save_run(ai_dir, record)
        ix.record_holdout_read(
            ai_dir,
            args.corpus,
            {
                "build_id": build_id,
                "run_id": record["run_id"],
                "question_set_hash": asked.set_hash,
                "holdout_hash": asked.holdout_hash,
                "read_on": kc.today(),
                "questions": len(outcomes),
                "config_version": number,
                "reason": reason,
            },
        )
    elif kc.writing(args):
        save_run(ai_dir, record)
    else:
        return 0
    finish(args)
    return 0


def step_thresholds(args) -> int:
    """Set the thresholds from the tuning questions; a conflict stops the flow."""
    ai_dir = args.corpus_dir.parent
    asked = question_set(args)
    chosen = asked.of_split(TUNE)
    if not chosen:
        print("There is no approved tuning question.")
        return 1
    _, latest = latest_config(ai_dir, args.corpus)
    settings = owner_settings(ai_dir, args.corpus)
    minimum = settings.get("min_found_retrievers", latest.min_found_retrievers)
    if minimum is not None and type(minimum) is not int:
        print(f"Stopped: min_found_retrievers in {OWNER_SETTINGS} is not a number.")
        return 1
    off = {
        "dense_min_score": None,
        "keyword_min_score": None,
        "extra_min_scores": None,
        "min_found_retrievers": minimum,
    }
    base = sr.RetrievalConfig.from_dict({**latest.as_dict(), **off})
    store = candidate(args, base)
    outcomes = evaluate(store, chosen, base)
    # The owner settings file first; a flag of this run wins over it.
    overrides = dict(settings.get("thresholds") or {})
    flags = {sr.DENSE: args.dense_min_score, sr.KEYWORD: args.keyword_min_score}
    for item in args.extra_min_score or []:
        slug, _, value = item.partition("=")
        flags[sr.extra_name(slug)] = float(value)
    overrides.update({k: v for k, v in flags.items() if v is not None})
    print(f"Served when at least {minimum or 'all'} retriever(s) find something.")
    found = establish(outcomes, overrides, minimum=minimum)
    unknown = sorted(set(overrides) - set(found))
    if unknown:
        print(f"Stopped: no retriever named {unknown}; check {OWNER_SETTINGS}.")
        return 1
    for name, item in found.items():
        print(
            f"{name}: threshold {item['threshold']} ({item['set_by']}), keeps "
            f"{item['hits_kept']} of {item['expected_hits']} expected hits, stops "
            f"{item['negatives_no_match']} of {item['negatives']} negative questions"
        )
    conflicts = [name for name, item in found.items() if item["conflict"]]
    if not kc.writing(args):
        return 0
    record = run_record(store, args.corpus, TUNE, outcomes, asked, base, None)
    save_run(ai_dir, record)
    meta = {
        "created": record["created"],
        "tuning_run_id": record["run_id"],
        "question_set": record["question_set"],
        "build_id": record["build_id"],
    }
    number = write_version(ai_dir, args.corpus, base, found, meta)
    print(f"Retrieval config version {number} written.")
    finish(args)
    if conflicts:
        print(f"Stopped: the threshold goals conflict for {conflicts}; you decide.")
        return 1
    return 0


def step_accept(args) -> int:
    ai_dir, corpus_id = args.corpus_dir.parent, args.corpus
    record = sr.read_record(corpus_id, args.corpus_dir)
    build_id = record["build_id"]
    asked = question_set(args)
    reads = read_runs(ai_dir, corpus_id, build_id, asked.holdout_hash)
    run = load_run(ai_dir, corpus_id, reads[-1]["run_id"]) if reads else None
    if run is None or run["question_set"]["hash"] != asked.set_hash:
        print(f"Build {build_id} has no holdout run of these questions.")
        return 1
    report = ix.check_integrity(corpus_id, args.corpus_dir, args.model_dir, kc.show)
    problems = list(report.problems)
    embedders = tuple(run["config"].get("embedders", []))
    if embedders:
        corpus = ix.read_corpus(corpus_id, args.corpus_dir, args.model_dir)
        for slug in embedders:
            problems += ix.verify(corpus, ix.PROFILES[slug], ai_dir)
    event = ix.designated_event(ai_dir, corpus_id)
    previous = base_run = None
    baselines = ()
    if event:
        previous = load_run(ai_dir, corpus_id, event["evaluation_run_id"])
        if asked.holdout_cohort:
            base_run = latest_run(ai_dir, corpus_id, BASE, build_id)
            found = [
                latest_run(ai_dir, corpus_id, split, event["build_id"])
                for split in (TUNE, HOLDOUT)
            ]
            baselines = tuple(r for r in found if r)
    checks = decide(run, previous, problems, base_run, baselines, reads=tuple(reads))
    print(f"Build {build_id}, holdout run {run['run_id']}")
    for item in checks:
        print(f"  {MARKS[item['passed']]} {item['check']}: {item['detail']}")
    if not args.dry_run:
        # Recorded like the holdout read, so a failed check reaches the findings.
        save_accept(ai_dir, corpus_id, build_id, run["run_id"], checks)
        finish(args)
    if any(item["passed"] is False for item in checks):
        print("The build cannot be designated.")
        return 1
    name = approver_name(args)
    if not name:
        print("The owner approves a designation: no name, so nothing is designated.")
        return 1
    if not kc.writing(args):
        return 0
    manifest = ix.read_manifest(corpus_id, args.corpus_dir)
    selection = manifest.get("selection") or {}
    body = {
        "build_id": build_id,
        "collection": record["collection"],
        "corpus_version": record["corpus_version"],
        "corpus_fingerprint": record["corpus_fingerprint"],
        "mode": record["mode"],
        "designated_on": kc.today(),
        "approver": name,
        "evaluation_run_id": run["run_id"],
        "question_set": run["question_set"],
        "config": run["config"],
        "config_version": run["config_version"],
        "checks": checks,
        "unit_snapshot": ix.unit_snapshot(manifest)
        if corpus_id == kc.CURATED_ID
        else {k: selection[k] for k in ("article_count", "id_list_hash")},
        "dense_extra": [
            ix.record_of(manifest, ix.PROFILES[slug])["collection"]
            for slug in embedders
        ],
    }
    designated = ix.designate(ai_dir, corpus_id, body)
    print(f"Designated build {build_id} (event {designated['event_hash'][:12]}).")
    fresh = freshness(corpus_id, args.corpus_dir, args.root)
    save_check(ai_dir, corpus_id, report, fresh)
    finish(args)
    return 0


def run_quality(args) -> int:
    """Every step in order for one corpus; a decision of the owner is never taken
    for the owner."""
    ai_dir = args.corpus_dir.parent
    print(f"== quality of {args.corpus} ==")
    if step_check(args):
        return 1
    waiting = step_approve_questions(args)
    asked = question_set(args)
    record = sr.read_record(args.corpus, args.corpus_dir)
    event = ix.designated_event(ai_dir, args.corpus)
    designated = (
        event
        and event["build_id"] == record["build_id"]
        and event["question_set"]["hash"] == asked.set_hash
    )
    if designated:
        print(f"Build {record['build_id']} is designated. Nothing to do.")
        return 0
    if step_evaluate(args, TUNE) or step_thresholds(args):
        return 1
    if args.dry_run or waiting:
        print("No holdout and no acceptance: dry run, or questions wait for approval.")
        return 0
    # The holdout run of the newest config is used when it exists; else the old
    # questions and the holdout are read with it.
    number, config = latest_config(ai_dir, args.corpus)
    reads = read_runs(ai_dir, args.corpus, record["build_id"], asked.holdout_hash)
    stored = reads[-1]["config"] if reads else None
    if stored and same_config(stored, config.as_dict()):
        print(f"The holdout was read with config version {number}; its run is used.")
        return step_accept(args)
    if asked.holdout_cohort and step_evaluate(args, BASE):
        return 1
    if step_evaluate(args, HOLDOUT):
        return 1
    return step_accept(args)
