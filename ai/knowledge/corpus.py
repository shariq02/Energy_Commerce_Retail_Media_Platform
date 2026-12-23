"""The knowledge corpora: files, units, approval and manifests.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: December 2026

Shared helpers (hashes, file writing, the write question, progress lines), the
curated Markdown units with their builder and approval, and the Wikipedia article
shards with their manifest. Metric, contract (with its quality rules), model card
(one per ecosystem) and approval rule (one unit) units are built from their source
files. Governance, pipeline and glossary units
are written by hand in the unit file itself. The Databricks notebook imports this
module, so it needs only PyYAML. Library only.
"""

from __future__ import annotations

import ast
import hashlib
import json
import re
import sys
import time
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
CORPUS_DIR = ROOT / "ai" / "knowledge_corpus"
MANIFEST_NAME = "manifest.json"
CURATED_ID = "curated"
WIKIPEDIA_ID = "wikipedia"
KIND_DIRS = {
    "metric": "metrics",
    "contract": "contracts",
    "governance": "governance",
    "pipeline": "pipeline",
    "glossary": "glossary",
    "model_card": "model_cards",
    "approval_rule": "approval_rules",
}
DERIVED_KINDS = ("metric", "contract", "model_card", "approval_rule")
# A kind that no longer exists: a build removes the files of its folder.
RETIRED_DIRS = {"rule": "rules"}
REQUIRED_HEADER = (
    "unit_id",
    "kind",
    "ecosystem",
    "source",
    "version",
    "last_updated",
    "approval",
)
HASH_BLOCK = 8 * 1024 * 1024
_FENCE = "---"
_SHA256 = re.compile(r"^[a-f0-9]{64}$")
_UNIT_ID = re.compile(r"^[a-z0-9_]+(\.[a-z0-9_]+)*$")


# --- hashes and files ---------------------------------------------------------


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_text(text: str) -> str:
    return sha256_bytes(text.encode("utf-8"))


def sha256_file(path: Path) -> str:
    # Line endings are normalised so a checkout on another system hashes the same.
    return sha256_bytes(Path(path).read_bytes().replace(b"\r\n", b"\n"))


def file_digest(path: Path, label: str | None = None, say=None) -> str:
    """SHA-256 of the bytes of a file, read in blocks; with `say`, progress lines."""
    digest = hashlib.sha256()
    total = max(1, round(Path(path).stat().st_size / 1e6))
    started, done, next_report = time.monotonic(), 0, 0
    with Path(path).open("rb") as handle:
        while block := handle.read(HASH_BLOCK):
            digest.update(block)
            done += len(block)
            if say and done >= next_report:
                say(progress_line(label, round(done / 1e6), total, started, "MB"))
                next_report = done + 64 * 1024 * 1024
    return digest.hexdigest()


def write_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8", newline="\n")


def json_text(data) -> str:
    return json.dumps(data, indent=2, sort_keys=True, ensure_ascii=False) + "\n"


def write_json(path: Path, data) -> None:
    write_text(path, json_text(data))


def read_json(path: Path, default=None):
    if not path.is_file():
        return default
    return json.loads(path.read_text(encoding="utf-8"))


def today() -> str:
    return datetime.now(UTC).date().isoformat()


# --- terminal -----------------------------------------------------------------

NOT_WRITTEN = "Nothing written. Use --apply, or answer y when asked, to write."


def show(line: str) -> None:
    print(line, flush=True)


def progress_line(
    label: str, done: int, total: int, started: float, unit: str = "chunks"
) -> str:
    used = max(time.monotonic() - started, 1e-9)
    rate = done / used
    left = (total - done) / rate if rate else 0.0
    return (
        f"  [{label}] {done}/{total} {unit} ({100 * done / max(total, 1):.1f}%) | "
        f"{used / 60:.1f} min elapsed | about {left / 60:.1f} min left | "
        f"{rate:.0f} {unit}/s"
    )


def add_write_mode(parser) -> None:
    """--apply writes without asking; --dry-run only prints; neither asks at the end."""
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--apply", action="store_true", help="write without asking")
    group.add_argument("--dry-run", action="store_true", help="print the plan only")


def is_interactive() -> bool:
    return sys.stdin.isatty()


def ask(question: str) -> str:
    try:
        return input(question).strip()
    except EOFError:
        return ""


def is_yes(answer: str) -> bool:
    return answer.strip().lower() in ("y", "yes")


def confirm_apply() -> bool:
    """Ask once whether to write. Only y or yes means yes; no terminal means no."""
    if not is_interactive():
        return False
    return is_yes(ask("Apply these changes? (y/yes or n/no): "))


def writing(args) -> bool:
    """True when the owner wants the result written; says so when not."""
    if args.apply or (not args.dry_run and confirm_apply()):
        return True
    print(NOT_WRITTEN)
    return False


# --- units --------------------------------------------------------------------


def validate_unit_id(unit_id: object, where: str) -> None:
    """A unit id becomes a file name, so it may hold only safe characters."""
    if not _UNIT_ID.fullmatch(str(unit_id)):
        raise ValueError(f"{where}: bad unit id {unit_id!r}")


def validate_sources(sources: object, kind: str, where: str) -> None:
    """A source is a repository path with the SHA-256 of what was read from it.

    A unit written by hand has no source. A path never points into ``docs`` or
    leaves the repository.
    """
    if not isinstance(sources, list) or (kind in DERIVED_KINDS and not sources):
        raise ValueError(f"{where}: source must be a list, not empty for {kind}")
    for entry in sources:
        if not isinstance(entry, dict) or set(entry) != {"path", "sha256"}:
            raise ValueError(f"{where}: bad source entry {entry!r}")
        if not _SHA256.match(str(entry["sha256"])):
            raise ValueError(f"{where}: a source has no valid sha256")
        text = str(entry["path"])
        path = Path(text)
        if (
            path.is_absolute()
            or text.startswith("/")
            or "\\" in text
            or {"docs", ".."} & set(path.parts)
        ):
            raise ValueError(f"{where}: a source path must be a tracked path")


def pending_approval() -> dict:
    return {
        "status": "pending",
        "approver": None,
        "approved_at": None,
        "approved_version": None,
        "approved_content_hash": None,
    }


def render_unit(header: dict, body: str) -> str:
    head = yaml.safe_dump(header, sort_keys=False, allow_unicode=True, width=1000)
    return f"{_FENCE}\n{head}{_FENCE}\n\n{body.strip()}\n"


def parse_unit(text: str) -> tuple[dict, str]:
    if not text.startswith(_FENCE + "\n"):
        raise ValueError("unit has no header")
    end = text.find("\n" + _FENCE + "\n", len(_FENCE))
    if end < 0:
        raise ValueError("unit header is not closed")
    header = yaml.safe_load(text[len(_FENCE) + 1 : end]) or {}
    return header, text[end + len(_FENCE) + 2 :].strip()


@dataclass
class Unit:
    path: Path
    header: dict
    body: str

    @property
    def unit_id(self) -> str:
        return self.header["unit_id"]

    @property
    def kind(self) -> str:
        return self.header["kind"]

    @property
    def content_hash(self) -> str:
        return sha256_text(self.body)

    @property
    def approval_status(self) -> str:
        """pending, approved, or stale: approved, but the body is no longer the
        text that was approved (or no body hash was recorded)."""
        approval = self.header["approval"]
        if approval["status"] != "approved":
            return approval["status"]
        if approval.get("approved_content_hash") != self.content_hash:
            return "stale"
        return "approved"


def read_unit(path: Path) -> Unit:
    header, body = parse_unit(path.read_text(encoding="utf-8"))
    missing = [key for key in REQUIRED_HEADER if key not in header]
    if missing:
        raise ValueError(f"{path}: header lacks {missing}")
    if header["kind"] not in KIND_DIRS:
        raise ValueError(f"{path}: unknown kind {header['kind']!r}")
    validate_unit_id(header["unit_id"], str(path))
    if path.stem != header["unit_id"] or path.parent.name != KIND_DIRS[header["kind"]]:
        raise ValueError(f"{path}: file name or folder does not match the header")
    validate_sources(header["source"], header["kind"], str(path))
    return Unit(path=path, header=header, body=body)


def scan_units(corpus_dir: Path) -> list[Unit]:
    units = [
        read_unit(path)
        for folder in KIND_DIRS.values()
        for path in sorted((corpus_dir / folder).glob("*.md"))
    ]
    return sorted(units, key=lambda unit: unit.unit_id)


def fingerprint(units: list[Unit]) -> str:
    lines = sorted(
        f"{unit.unit_id}\t{unit.header['version']}\t{unit.content_hash}"
        for unit in units
    )
    return sha256_text("\n".join(lines))


def write_manifest(corpus_dir: Path) -> dict:
    """Rebuild the owned manifest fields; keys that other code added are kept."""
    units = scan_units(corpus_dir)
    path = corpus_dir / MANIFEST_NAME
    previous = read_json(path, {})
    current = fingerprint(units)
    version = previous.get("corpus_version", 0)
    if current != previous.get("fingerprint"):
        version += 1
    manifest = dict(previous)
    manifest.update(
        {
            "corpus_version": version,
            "fingerprint": current,
            "unit_count": len(units),
            "units_by_kind": {
                kind: sum(1 for unit in units if unit.kind == kind)
                for kind in KIND_DIRS
            },
            "approval": {
                status: sum(1 for unit in units if unit.approval_status == status)
                for status in ("approved", "pending", "stale")
            },
            "units": [
                {
                    "unit_id": unit.unit_id,
                    "kind": unit.kind,
                    "ecosystem": unit.header["ecosystem"],
                    "path": f"{KIND_DIRS[unit.kind]}/{unit.unit_id}.md",
                    "version": unit.header["version"],
                    "content_hash": unit.content_hash,
                    "approval_status": unit.approval_status,
                }
                for unit in units
            ],
        }
    )
    if not path.exists() or path.read_text(encoding="utf-8") != json_text(manifest):
        write_json(path, manifest)
    return manifest


# --- derived units ------------------------------------------------------------

METRICS_FILE = Path("src/schemas/mappings/analytics_rules.yml")
CONTRACTS_DIR = Path("src/schemas/contracts")
ECOSYSTEM_MAP = Path("src/schemas/reference/source_ecosystem_map.yml")
MODEL_CARDS_DIR = Path("src/model_cards")
APPROVAL_RULES_FILE = Path("databricks/models/_model_lib.py")
# Sections of a model card that become part of its unit, in card order. The sections
# Training and Data (run ids, parameters, row counts, libraries, processor) stay out.
CARD_SECTIONS = (
    "Decision",
    "Purpose and task",
    "Intended use",
    "Out of scope",
    "Flags",
    "Conditions and known limits",
    "Disclosures",
    "Revalidation trigger",
    "Baseline fallback",
)
CARD_METRIC_ROWS = (
    "skill_primary",
    "skill_primary_ci_low",
    "skill_primary_ci_high",
)
_CARD_TITLE = re.compile(r"^# Model card: (\S+)", re.MULTILINE)
_CARD_MODEL = re.compile(
    r"^_model `([^`]+)`.*?primary metric `([^`]+)` \(([^)]*)\)", re.MULTILINE
)


def clean_text(text: str) -> str:
    paragraphs = [" ".join(part.split()) for part in str(text).strip().split("\n\n")]
    return "\n\n".join(part for part in paragraphs if part)


def _derived(unit_id, kind, ecosystem, relative: Path, digest: str, body: str) -> dict:
    return {
        "unit_id": unit_id,
        "kind": kind,
        "ecosystem": ecosystem,
        "sources": [{"path": relative.as_posix(), "sha256": digest}],
        "body": body,
    }


def _rows_hash(rows) -> str:
    """Hash of the rows read from a file, so other edits of the file do not count."""
    return sha256_text(json.dumps(rows, sort_keys=True, ensure_ascii=False))


def metric_units(root: Path) -> list[dict]:
    data = yaml.safe_load((root / METRICS_FILE).read_text(encoding="utf-8"))
    return [
        _derived(
            f"metric.{metric['metric_key']}",
            "metric",
            metric["ecosystem"],
            METRICS_FILE,
            _rows_hash(metric),
            (
                f"# Metric: {metric['metric_key']}\n\n"
                f"**Definition:** {clean_text(metric['definition'])}\n\n"
                f"**Grain:** {clean_text(metric['grain'])}"
            ),
        )
        for metric in data["metrics"]
    ]


def contract_units(root: Path) -> list[dict]:
    mappings = yaml.safe_load((root / ECOSYSTEM_MAP).read_text(encoding="utf-8"))
    ecosystems = {
        entry["source_system"]: entry["ecosystem"]
        for entry in mappings["mappings"]
        if isinstance(entry, dict) and "ecosystem" in entry
    }
    units = []
    for path in sorted((root / CONTRACTS_DIR).glob("*.yml")):
        contract = yaml.safe_load(path.read_text(encoding="utf-8"))
        if not isinstance(contract, dict) or "source" not in contract:
            continue
        source, relative = contract["source"], CONTRACTS_DIR / path.name
        ecosystem = ecosystems[contract["source_system"]]
        # One paragraph per quality rule, after the description of the contract.
        rules = [
            clean_text(
                f"Rule {rule['id']} ({source}): expression {rule['expr']}; "
                f"severity {rule['severity']}."
            )
            for rule in contract.get("quality_rules") or []
        ]
        body = "\n\n".join(
            [f"# Contract: {source}", clean_text(contract["description"]), *rules]
        )
        units.append(
            _derived(
                f"contract.{source}",
                "contract",
                ecosystem,
                relative,
                sha256_file(path),
                body,
            )
        )
    return units


def card_sections(text: str) -> dict[str, str]:
    """The text of each `## ` section of a model card, keyed by its heading."""
    parts = re.split(r"^## (.+)$", text, flags=re.MULTILINE)
    return {parts[i].strip(): parts[i + 1].strip() for i in range(1, len(parts) - 1, 2)}


def card_metric_lines(section: str, primary: str) -> list[str]:
    """One line per row of the primary metric and of its skill and interval, from
    the first metric table of the card."""
    rows = [
        [cell.strip() for cell in line.strip().strip("|").split("|")]
        for line in section.splitlines()
        if line.startswith("|")
    ]
    if len(rows) < 3:
        return []
    header = rows[0]
    lines = []
    for row in rows[2:]:
        if row[0] not in (primary, *CARD_METRIC_ROWS):
            continue
        cells = [f"{header[i]} {row[i]}" for i in range(1, len(row)) if row[i]]
        lines.append(f"- {row[0]}: " + "; ".join(cells))
    return lines


def model_card_body(text: str) -> tuple[str, str]:
    """(task id, unit body) of one model card file."""
    title = _CARD_TITLE.search(text)
    meta = _CARD_MODEL.search(text)
    if not title or not meta:
        raise ValueError("a model card has no title or no model line")
    task, (model, primary, direction) = title.group(1), meta.groups()
    sections = card_sections(text)
    paragraphs = [
        f"# Model card: {task}",
        f"_model `{model}`, primary metric `{primary}` ({direction})_",
    ]
    for name in CARD_SECTIONS[:4]:
        if name in sections:
            paragraphs.append(f"## {name}\n{sections[name]}")
    metrics = card_metric_lines(sections.get("Metrics", ""), primary)
    if metrics:
        paragraphs.append("## Primary metric\n" + "\n".join(metrics))
    for name in CARD_SECTIONS[4:]:
        if name in sections:
            paragraphs.append(f"## {name}\n{sections[name]}")
    return task, "\n\n".join(paragraphs)


def model_card_units(root: Path) -> list[dict]:
    """One unit per ecosystem. Each paragraph starts with the task id, so a chunk
    that holds only a part of the unit still says which card it belongs to."""
    cards = defaultdict(list)
    for path in sorted((root / MODEL_CARDS_DIR).glob("*/*.md")):
        task, body = model_card_body(path.read_text(encoding="utf-8"))
        parts = [part for part in body.split("\n\n") if part.strip()]
        source = {
            "path": path.relative_to(root).as_posix(),
            "sha256": sha256_file(path),
        }
        text = "\n\n".join(f"[{task}] {part}" for part in parts)
        cards[path.parent.name].append((source, text))
    return [
        {
            "unit_id": f"model_card.{ecosystem}",
            "kind": "model_card",
            "ecosystem": ecosystem,
            "sources": [source for source, _ in items],
            "body": "\n\n".join(body for _, body in items),
        }
        for ecosystem, items in sorted(cards.items())
    ]


def read_approval_rules(path: Path) -> list[dict]:
    """The rules of APPROVAL_RULES read without running the notebook library: one
    dict per rule id, with the class, the description and the parameters."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    for node in tree.body:
        targets = node.targets if isinstance(node, ast.Assign) else []
        if any(isinstance(t, ast.Name) and t.id == "APPROVAL_RULES" for t in targets):
            rows = ast.literal_eval(node.value)
            break
    else:
        raise ValueError(f"no APPROVAL_RULES in {path}")
    rules: dict[str, dict] = {}
    for rule_id, rule_class, description, parameter, value in rows:
        rule = rules.setdefault(
            rule_id,
            {
                "rule_id": rule_id,
                "class": rule_class,
                "description": description,
                "parameters": [],
            },
        )
        if parameter:
            rule["parameters"].append(f"{parameter} {value}")
    return list(rules.values())


def approval_rule_units(root: Path) -> list[dict]:
    """One unit with one paragraph per approval rule."""
    rules = read_approval_rules(root / APPROVAL_RULES_FILE)
    paragraphs = []
    for rule in rules:
        text = (
            f"Approval rule {rule['rule_id']}. Class: {rule['class']}. "
            f"Description: {clean_text(rule['description'])}"
        )
        if rule["parameters"]:
            text += f" Parameters: {', '.join(rule['parameters'])}."
        paragraphs.append(text)
    body = "\n\n".join(["# Approval rules", *paragraphs])
    return [
        _derived(
            "approval_rule.all_rules",
            "approval_rule",
            "shared",
            APPROVAL_RULES_FILE,
            _rows_hash(rules),
            body,
        )
    ]


def derived_units(root: Path = ROOT) -> list[dict]:
    """One dict per derived unit: unit_id, kind, ecosystem, sources, body."""
    units = (
        metric_units(root)
        + contract_units(root)
        + model_card_units(root)
        + approval_rule_units(root)
    )
    counts = Counter(unit["unit_id"] for unit in units)
    duplicates = sorted(unit_id for unit_id, n in counts.items() if n > 1)
    if duplicates:
        raise ValueError(f"duplicate unit ids: {duplicates}")
    return units


# --- writing and approving units ----------------------------------------------

ACTIONS = ("created", "revised", "refreshed", "removed", "unchanged")


@dataclass
class Plan:
    unit_id: str
    kind: str
    path: Path
    action: str
    text: str | None = None


def plan_unit(corpus_dir: Path, unit: dict, day: str) -> Plan:
    """Decide what writing this unit would do; nothing is written.

    created: new, pending. revised: body changed, version rises, approval cleared.
    refreshed: same body, other header values -- version and approval kept.
    unchanged: no write.
    """
    unit_id, kind = unit["unit_id"], unit["kind"]
    validate_unit_id(unit_id, unit_id)
    validate_sources(unit["sources"], kind, unit_id)
    body = unit["body"].strip()
    path = corpus_dir / KIND_DIRS[kind] / f"{unit_id}.md"
    header = {
        "unit_id": unit_id,
        "kind": kind,
        "ecosystem": unit["ecosystem"],
        "source": unit["sources"],
        "version": 1,
        "last_updated": day,
        "approval": pending_approval(),
    }
    if not path.exists():
        return Plan(unit_id, kind, path, "created", render_unit(header, body))
    old_header, old_body = parse_unit(path.read_text(encoding="utf-8"))
    if old_body != body:
        header["version"] = int(old_header["version"]) + 1
        return Plan(unit_id, kind, path, "revised", render_unit(header, body))
    for key in ("version", "last_updated", "approval"):
        header[key] = old_header[key]
    if header == old_header:
        return Plan(unit_id, kind, path, "unchanged")
    return Plan(unit_id, kind, path, "refreshed", render_unit(header, body))


def plan_units(corpus_dir: Path, root: Path = ROOT) -> list[Plan]:
    """The plan of every derived unit; a derived unit without a source is removed."""
    day = today()
    plans = [plan_unit(corpus_dir, unit, day) for unit in derived_units(root)]
    produced = {plan.unit_id for plan in plans}
    folders = {**{kind: KIND_DIRS[kind] for kind in DERIVED_KINDS}, **RETIRED_DIRS}
    plans += [
        Plan(path.stem, kind, path, "removed")
        for kind, folder in folders.items()
        for path in sorted((corpus_dir / folder).glob("*.md"))
        if path.stem not in produced
    ]
    return plans


def print_plans(plans: list[Plan]) -> None:
    """Counts per kind, then the ids of every unit that changes."""
    counts = Counter((plan.kind, plan.action) for plan in plans)
    for kind in (*DERIVED_KINDS, *RETIRED_DIRS):
        print(f"{kind}: " + ", ".join(f"{a} {counts[(kind, a)]}" for a in ACTIONS))
    for action in ACTIONS[:-1]:
        for plan in plans:
            if plan.action == action:
                print(f"  {action}: {plan.unit_id}")


def apply_plans(plans: list[Plan], corpus_dir: Path) -> dict:
    for plan in plans:
        if plan.action == "removed":
            plan.path.unlink()
        elif plan.text is not None:
            write_text(plan.path, plan.text)
    return write_manifest(corpus_dir)


def needs_approval(unit: Unit) -> bool:
    return (
        unit.approval_status != "approved"
        or unit.header["approval"]["approved_version"] != unit.header["version"]
    )


def approved_text(unit: Unit, approver: str, day: str) -> str:
    """The unit with its approval. A text edited by hand since its last approval
    gets the next version."""
    header = dict(unit.header)
    old = header["approval"]
    if (
        old.get("approved_content_hash") not in (None, unit.content_hash)
        and old.get("approved_version") == header["version"]
    ):
        header["version"] = int(header["version"]) + 1
        header["last_updated"] = day
    header["approval"] = {
        "status": "approved",
        "approver": approver,
        "approved_at": day,
        "approved_version": header["version"],
        "approved_content_hash": unit.content_hash,
    }
    return render_unit(header, unit.body)


def approve_chosen(corpus_dir: Path, chosen: list[Unit], approver: str) -> dict:
    day = today()
    for unit in chosen:
        write_text(unit.path, approved_text(unit, approver, day))
    return write_manifest(corpus_dir)


# --- Wikipedia corpus ---------------------------------------------------------

ARTICLE_KIND = "wikipedia_article"
UNIT_PREFIX = "wikipedia."
MODE = "development"
SHARD_DIR_NAME = "shards"
TERMS_NAME = "selection_terms.yml"
EDGES_NAME = "edges.jsonl"
EDGE_KEYS = {"source_id", "target_id", "click_count"}
ARTICLE_KEYS = (
    "unit_id",
    "kind",
    "version",
    "title",
    "revision_timestamp",
    "snapshot",
    "ecosystem",
    "selection_term",
    "rule_version",
    "sections",
    "content_hash",
)
_ARTICLE_ID = re.compile(r"^wikipedia\.\d+$")
_ECOSYSTEM = re.compile(r"^[a-z_]+$")


@dataclass(frozen=True)
class Terms:
    """The selection rule: ordered (ecosystem, term) pairs, a cap per term."""

    version: int
    cap_per_term: int
    pairs: tuple[tuple[str, str], ...]
    file_hash: str


def load_terms(path) -> Terms:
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
    return Terms(version, cap, tuple(pairs), sha256_bytes(raw))


def unit_hash(title: str, sections: list[dict]) -> str:
    """Ties a chunk to the text of its article."""
    payload = json.dumps(
        {"title": title, "sections": sections},
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
    )
    return sha256_text(payload)


def article_unit(
    row: dict, sections: list[dict], ecosystem: str, term: str, terms: Terms
) -> dict:
    """The article unit of one row of the selected table."""
    title = str(row["title"])
    stamp = row["revision_timestamp"]
    stamp = stamp.isoformat() if hasattr(stamp, "isoformat") else str(stamp)
    return {
        "unit_id": f"{UNIT_PREFIX}{int(row['article_id'])}",
        "kind": ARTICLE_KIND,
        "version": int(row["revision_id"]),
        "title": title,
        "revision_timestamp": stamp,
        "snapshot": row["snapshot"],
        "ecosystem": ecosystem,
        "selection_term": term,
        "rule_version": terms.version,
        "sections": sections,
        "content_hash": unit_hash(title, sections),
    }


def validate_article(unit: object, where: str) -> None:
    """Check one article unit read from a shard; a bad unit stops the build."""
    if not isinstance(unit, dict) or [k for k in ARTICLE_KEYS if k not in unit]:
        raise ValueError(f"{where}: article lacks required keys")
    if unit["kind"] != ARTICLE_KIND or not _ARTICLE_ID.fullmatch(str(unit["unit_id"])):
        raise ValueError(f"{where}: bad kind or unit id {unit['unit_id']!r}")
    sections = unit["sections"]
    if not isinstance(sections, list) or not sections:
        raise ValueError(f"{where}: article has no sections")
    if any(not str(section.get("text", "")).strip() for section in sections):
        raise ValueError(f"{where}: empty section in {unit['unit_id']}")
    if unit_hash(unit["title"], sections) != unit["content_hash"]:
        raise ValueError(f"{where}: content hash differs for {unit['unit_id']}")


def write_shard(path: Path, units: list[dict]) -> None:
    """Write one shard, one article per line."""
    write_text(
        path,
        "".join(
            json.dumps(unit, ensure_ascii=False, sort_keys=True) + "\n"
            for unit in units
        ),
    )


def scan_shards(shard_dir: Path, progress=None) -> tuple[list[dict], list[dict]]:
    """Every article and one entry per shard (name, SHA-256, count)."""
    articles, entries = [], []
    paths = sorted(shard_dir.glob("shard_*.jsonl"))
    started = time.monotonic()
    for number, path in enumerate(paths, 1):
        shard = []
        lines = path.read_text(encoding="utf-8").splitlines()
        for position, line in enumerate(lines, 1):
            unit = json.loads(line)
            validate_article(unit, f"{path.name}:{position}")
            shard.append(unit)
        articles.extend(shard)
        entries.append(
            {"name": path.name, "sha256": sha256_file(path), "articles": len(shard)}
        )
        if progress:
            progress(progress_line("shards", number, len(paths), started, "files"))
    if not articles:
        raise FileNotFoundError(f"no shard files with articles in {shard_dir}")
    if len({unit["unit_id"] for unit in articles}) != len(articles):
        raise ValueError("an article id appears twice in the shards")
    snapshots = {unit["snapshot"] for unit in articles}
    if len(snapshots) != 1:
        raise ValueError(f"shards come from more snapshots: {sorted(snapshots)}")
    return articles, entries


def scan_edges(path: Path, articles: list[dict]) -> dict | None:
    """Check the edge file against the articles; None when there is no file."""
    if not path.is_file():
        return None
    known = {int(unit["unit_id"].removeprefix(UNIT_PREFIX)) for unit in articles}
    pairs = set()
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        edge = json.loads(line)
        where = f"{path.name}:{number}"
        if set(edge) != EDGE_KEYS or edge["click_count"] < 1:
            raise ValueError(f"{where}: bad edge {edge!r}")
        pair = (edge["source_id"], edge["target_id"])
        if pair[0] == pair[1] or pair in pairs:
            raise ValueError(f"{where}: self-loop or repeated edge {pair}")
        if not set(pair) <= known:
            raise ValueError(f"{where}: an edge end is not a selected article")
        pairs.add(pair)
    return {"file": path.name, "sha256": sha256_file(path), "edges": len(pairs)}


def approval_status(approval: dict | None, selection: dict) -> str:
    """pending: never approved. stale: approved, but the rule or the list changed."""
    if not approval or approval.get("status") != "approved":
        return "pending"
    same = all(
        approval.get(key) == selection[key]
        for key in ("rule_version", "terms_hash", "id_list_hash")
    )
    return "approved" if same else "stale"


def wikipedia_manifest(wiki_dir: Path, progress=None) -> tuple[dict, list[dict]]:
    """(the manifest that the local files give, the articles); nothing is written."""
    previous = read_json(wiki_dir / MANIFEST_NAME, {})
    articles, shards = scan_shards(wiki_dir / SHARD_DIR_NAME, progress)
    terms = load_terms(wiki_dir / TERMS_NAME)
    versions = {unit["rule_version"] for unit in articles}
    if versions != {terms.version}:
        raise ValueError(
            f"shards were built with rule version(s) {sorted(versions)}, "
            f"the terms file is version {terms.version}"
        )
    id_lines = sorted(
        f"{unit['unit_id']}\t{unit['version']}\t{unit['content_hash']}"
        for unit in articles
    )
    selection = {
        "rule_version": terms.version,
        "terms_hash": terms.file_hash,
        "cap_per_term": terms.cap_per_term,
        "id_list_hash": sha256_text("\n".join(id_lines)),
        "article_count": len(articles),
    }
    edges = scan_edges(wiki_dir / EDGES_NAME, articles)
    mark = sha256_text(
        "\n".join(
            [s["sha256"] for s in shards]
            + [terms.file_hash, edges["sha256"] if edges else ""]
        )
    )
    version = previous.get("corpus_version", 0)
    approval = dict(previous.get("approval") or {})
    approval["status"] = approval_status(approval, selection)
    data = {
        "corpus_id": WIKIPEDIA_ID,
        "mode": MODE,
        "snapshot": articles[0]["snapshot"],
        "corpus_version": version + (mark != previous.get("fingerprint")),
        "fingerprint": mark,
        "article_count": len(articles),
        "shards": shards,
        "edges": edges,
        "selection": selection,
        "articles_by_term": dict(
            sorted(Counter(unit["selection_term"] for unit in articles).items())
        ),
        "approval": approval,
    }
    # The index build owns these keys; a rebuild of the manifest keeps them.
    for key in ("embedding", "embedding_extra"):
        if key in previous:
            data[key] = previous[key]
    return data, articles


def approve_wikipedia(data: dict, approver: str) -> dict:
    """The manifest with the approval of the current rule and article list."""
    selection = data["selection"]
    record = {
        "status": "approved",
        "mode": MODE,
        "approver": approver,
        "approved_at": today(),
        **{
            key: selection[key]
            for key in ("rule_version", "terms_hash", "id_list_hash", "article_count")
        },
    }
    return {**data, "approval": record}
