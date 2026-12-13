"""Language model calls: one call for every backend, fallback, router, model choice.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: December 2026

Every backend takes the chat format of the OpenAI API. A hosted backend is a
Databricks serving endpoint (<host>/serving-endpoints/<name>/invocations); a local
backend (llama.cpp) serves /v1/chat/completions on the local host of the cluster, on
the CPU, from a release archive with a pinned hash. `chat` never raises: it returns a
`Reply` with a status,
and its error text passes the redaction of the tool library. `call` tries a role,
then the next roles of the fallback order, after a failure or a reply that stopped
at the token limit before any text; a transient failure (a timeout, no connection,
HTTP 408, 429 or 5xx) is tried again first. The router picks a role by
the rule of `inference.yml`. A tool call of a reply runs only through
`ai.mcp_servers.invoke.invoke_tool`.

Tool choice is scored with the question, metric and gate functions of
`ai.knowledge.quality`: the expected tool counts as found only when it is the first
tool that the model calls; a negative question passes when the model calls no tool
and the call did not fail. The main and the fallback model are the two hosted models
with the best gate result, share of right first tools, share of right refusals,
fewest failed calls and lowest median time, in this order. The choice is provisional
while a question waits for approval.

The command lists the tool questions; in a terminal it asks for the approver name and
then whether to approve the waiting questions (y or yes). --approver gives the name,
--apply writes without asking, --dry-run never writes.

Command: python -m ai.inference
"""

from __future__ import annotations

import argparse
import ctypes
import hashlib
import json
import math
import os
import re
import statistics
import subprocess
import sys
import tarfile
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import requests
import yaml

from ai.knowledge import corpus as kc
from ai.knowledge import quality as ql
from ai.mcp_servers import contracts
from ai.tools import common as cm

CONFIG = Path(__file__).with_name("inference.yml")
QUALITY_DIR = Path(__file__).with_name("inference_quality")
QUESTIONS_FILE = QUALITY_DIR / "questions.yml"
RUNS_DIR = QUALITY_DIR / "runs"
CHOICE_FILE = QUALITY_DIR / "choice.json"
HOSTED = "databricks_serving"
LOCAL = "openai_server"
BACKEND_KINDS = (HOSTED, LOCAL)
CONFIG_KEYS = (
    "backends",
    "roles",
    "fallback_order",
    "candidates",
    "local_model",
    "router",
    "limits",
    "tool_prompt",
)
TOOL_CLASSES = (
    "metric_series",
    "period_comparison",
    "condition_summary",
    "grouped_metric",
    "model_record",
    "quality_record",
    "knowledge_lookup",
)
# the ecosystems of servers.yml, and the platform (models, quality, knowledge)
TOOL_KINDS = (*cm.domain_ecosystems(cm.load_scopes()), "platform")
TRANSIENT_HTTP = frozenset({408, 429, 500, 502, 503, 504})
OK = "ok"
FAILED = "failed"
FINAL = "final"
PROVISIONAL = "provisional"
ERROR_LIMIT = 300
PROGRESS_EVERY = 10
_RUN_NAME = re.compile(r"[^A-Za-z0-9_.-]")


# --- configuration --------------------------------------------------------------


@dataclass(frozen=True)
class ModelRef:
    role: str
    backend: str
    name: str


@dataclass(frozen=True)
class Settings:
    """The workspace URL and a function that gives the auth headers of one call (a
    token can change during a run). A local backend needs neither."""

    host: str = ""
    headers: Callable[[], dict[str, str]] = dict


def hosted_settings(values: Mapping[str, str]) -> Settings:
    """The settings of the hosted endpoints outside Databricks, from the values of
    `.env`: the workspace host and the token of the serving endpoints."""
    needed = ("DATABRICKS_HOST", cm.SERVING_TOKEN_KEY)
    missing = [key for key in needed if not values.get(key)]
    if missing:
        raise RuntimeError(f".env has no {', '.join(missing)}")
    token = values[cm.SERVING_TOKEN_KEY]
    return Settings(
        host=values["DATABRICKS_HOST"],
        headers=lambda: {"Authorization": f"Bearer {token}"},
    )


def load_config(path: Path = CONFIG) -> dict:
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    missing = [key for key in CONFIG_KEYS if key not in data]
    if missing:
        raise ValueError(f"{path.name}: missing {missing}")
    for name, backend in data["backends"].items():
        if backend.get("kind") not in BACKEND_KINDS:
            raise ValueError(f"backend {name}: unknown kind {backend.get('kind')!r}")
        if backend["kind"] == LOCAL:
            for key in ("port", "archive", "binary", "serve"):
                if key not in backend:
                    raise ValueError(f"backend {name}: missing {key}")
    for role, entry in data["roles"].items():
        if entry.get("backend") not in data["backends"] or not entry.get("name"):
            raise ValueError(f"role {role}: needs a known backend and a name")
    router = data["router"]
    named = [*data["fallback_order"], router["default"], *router["rules"].values()]
    unknown = sorted({role for role in named if role not in data["roles"]})
    if unknown:
        raise ValueError(f"unknown role(s): {unknown}")
    return data


def model_ref(config: dict, role: str) -> ModelRef:
    entry = config["roles"][role]
    return ModelRef(role, entry["backend"], entry["name"])


def base_url(backend: dict) -> str:
    return f"http://127.0.0.1:{backend['port']}/v1"


def endpoint_url(config: dict, ref: ModelRef, settings: Settings) -> str:
    backend = config["backends"][ref.backend]
    if backend["kind"] == HOSTED:
        host = settings.host.rstrip("/")
        if not host.startswith("http"):
            host = f"https://{host}"
        return f"{host}/serving-endpoints/{ref.name}/invocations"
    return f"{base_url(backend)}/chat/completions"


# --- one call -------------------------------------------------------------------


@dataclass
class Reply:
    model: str
    backend: str
    status: str
    text: str = ""
    tool_calls: list[dict] = field(default_factory=list)
    latency_ms: int = 0
    http_status: int | None = None
    error: str = ""
    transient: bool = False
    prompt_tokens: int | None = None
    completion_tokens: int | None = None
    # "length" when the reply stopped at max_tokens
    finish_reason: str | None = None


def request_body(
    config: dict, ref: ModelRef, messages: list[dict], tools: list[dict] | None
) -> dict:
    limits = config["limits"]
    body: dict[str, Any] = {
        "messages": messages,
        "max_tokens": limits["max_tokens"],
        "temperature": limits["temperature"],
    }
    if tools:
        body["tools"] = tools
        body["tool_choice"] = "auto"
    if config["backends"][ref.backend]["kind"] == LOCAL:
        body["model"] = ref.name
    return body


def message_text(content: Any) -> str:
    """The text of a message; a list of parts (a reasoning model) keeps its text
    parts only."""
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        return "".join(
            part.get("text", "")
            for part in content
            if isinstance(part, dict) and part.get("type") == "text"
        )
    return ""


def parse_tool_calls(raw: Any) -> list[dict]:
    """name, arguments (a dict) and whether the arguments were valid JSON."""
    calls = []
    for item in raw or []:
        function = item.get("function") or {}
        text = function.get("arguments")
        try:
            arguments = json.loads(text) if isinstance(text, str) else (text or {})
            valid = isinstance(arguments, dict)
        except ValueError:
            arguments, valid = {}, False
        calls.append(
            {
                "id": item.get("id") or "",
                "name": str(function.get("name") or ""),
                "arguments": arguments if valid else {},
                "valid_arguments": valid,
            }
        )
    return calls


def safe_error(text: object) -> str:
    return cm.clean_text(cm.redact(str(text)), ERROR_LIMIT)


def chat(
    config: dict,
    ref: ModelRef,
    messages: list[dict],
    settings: Settings,
    *,
    tools: list[dict] | None = None,
    post: Callable[..., Any] | None = None,
) -> Reply:
    """One request to one model; never raises."""
    limits = config["limits"]
    post = post or requests.post
    reply = Reply(model=ref.name, backend=ref.backend, status=FAILED)
    headers = {"Content-Type": "application/json"}
    started = time.monotonic()
    try:
        if config["backends"][ref.backend]["kind"] == HOSTED:
            headers.update(settings.headers())
        response = post(
            endpoint_url(config, ref, settings),
            json=request_body(config, ref, messages, tools),
            headers=headers,
            timeout=(limits["connect_seconds"], limits["read_seconds"]),
        )
    except requests.Timeout:
        reply.error, reply.transient = "timeout", True
    except requests.ConnectionError as exc:
        reply.error = safe_error(f"no connection ({type(exc).__name__})")
        reply.transient = True
    except Exception as exc:
        reply.error = safe_error(f"the request failed ({type(exc).__name__})")
    else:
        reply.http_status = response.status_code
        if response.status_code != 200:
            reply.error = safe_error(f"HTTP {response.status_code}: {response.text}")
            reply.transient = response.status_code in TRANSIENT_HTTP
        else:
            try:
                body = response.json()
                choice = body["choices"][0]
                message = choice["message"]
                reply.finish_reason = choice.get("finish_reason")
                reply.text = message_text(message.get("content"))
                reply.tool_calls = parse_tool_calls(message.get("tool_calls"))
                usage = body.get("usage") or {}
                reply.prompt_tokens = usage.get("prompt_tokens")
                reply.completion_tokens = usage.get("completion_tokens")
                reply.status = OK
            except (ValueError, KeyError, IndexError, TypeError, AttributeError):
                reply.error = "the response has no message"
    reply.latency_ms = int((time.monotonic() - started) * 1000)
    return reply


def chat_with_retry(
    config: dict,
    ref: ModelRef,
    messages: list[dict],
    settings: Settings,
    *,
    tools: list[dict] | None = None,
    post: Callable[..., Any] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> list[Reply]:
    """The replies of one model; a transient failure is tried again."""
    limits = config["limits"]
    replies = []
    for attempt in range(limits["attempts"]):
        reply = chat(config, ref, messages, settings, tools=tools, post=post)
        replies.append(reply)
        if reply.status == OK or not reply.transient:
            break
        if attempt + 1 < limits["attempts"]:
            sleep(limits["backoff_seconds"] * (attempt + 1))
    return replies


def fallback_chain(config: dict, role: str) -> list[str]:
    """The role, then the roles after it in the fallback order (all of them when the
    role is not in the order)."""
    order = list(config["fallback_order"])
    after = order[order.index(role) + 1 :] if role in order else order
    return list(dict.fromkeys([role, *after]))


def cut_before_text(reply: Reply) -> bool:
    """True for a reply that stopped at the token limit with no text and no tool
    call (a reasoning model that spent the limit on its reasoning)."""
    return (
        reply.status == OK
        and reply.finish_reason == "length"
        and not reply.text.strip()
        and not reply.tool_calls
    )


def call(
    config: dict,
    role: str,
    messages: list[dict],
    settings: Settings,
    *,
    tools: list[dict] | None = None,
    post: Callable[..., Any] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> list[Reply]:
    """Every reply of the fallback chain; the last one is the answer. A reply cut
    before any text goes on to the next role, like a failure."""
    replies: list[Reply] = []
    for name in fallback_chain(config, role):
        ref = model_ref(config, name)
        replies += chat_with_retry(
            config, ref, messages, settings, tools=tools, post=post, sleep=sleep
        )
        if replies[-1].status == OK and not cut_before_text(replies[-1]):
            break
    return replies


def route(config: dict, task: str) -> str:
    """The role of a task by the rule of the router; an unknown task gets the
    default role."""
    router = config["router"]
    return router["rules"].get(task, router["default"])


def learned_router_allowed(config: dict, checked_examples: int) -> bool:
    """A learned router may replace the rule only after this many checked examples."""
    return checked_examples >= config["router"]["learned_after"]


# --- tools ----------------------------------------------------------------------


def plain_schema(schema: Any) -> Any:
    """A tool input schema that hosted endpoints accept: no titles, and an optional
    value written as anyOf [type, null] becomes that type (it is not required)."""
    if isinstance(schema, list):
        return [plain_schema(item) for item in schema]
    if not isinstance(schema, dict):
        return schema
    out = {k: plain_schema(v) for k, v in schema.items() if k != "title"}
    options = out.get("anyOf")
    if isinstance(options, list):
        kept = [o for o in options if o != {"type": "null"}]
        if len(kept) == 1 and len(kept) < len(options):
            del out["anyOf"]
            out = {**kept[0], **out}
    return out


def tool_specs(lock: dict | None = None, servers: Iterable[str] | None = None) -> list:
    """The active tools of the contract lock in the tools format of the chat API."""
    lock = lock if lock is not None else contracts.read_lock()
    wanted = set(servers) if servers is not None else None
    specs = []
    for name, entry in sorted(lock["tools"].items()):
        if entry.get("status") != "active":
            continue
        if wanted is not None and entry["server"] not in wanted:
            continue
        definition = entry["definition"]
        specs.append(
            {
                "type": "function",
                "function": {
                    "name": name,
                    "description": " ".join(definition.get("description", "").split()),
                    "parameters": plain_schema(definition["inputSchema"]),
                },
            }
        )
    return specs


async def run_tool_calls(reply: Reply, ctx: Any) -> list:
    """The evidence of each tool call of a reply, through the invocation layer."""
    from ai.mcp_servers import invoke as iv

    return [
        await iv.invoke_tool(iv.ToolCall(c["name"], c["arguments"]), ctx)
        for c in reply.tool_calls
    ]


def rounded(value: Any, digits: int) -> Any:
    """`value` with each float rounded: to `digits` decimals, or to `digits`
    significant digits under 1, so a small value does not become 0; a whole float
    becomes an int (a count reads 252556, not 252556.0)."""
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            return value
        if value.is_integer():
            return int(value)
        if abs(value) >= 1:
            return round(value, digits)
        return round(value, digits - 1 - math.floor(math.log10(abs(value))))
    if isinstance(value, dict):
        return {key: rounded(item, digits) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [rounded(item, digits) for item in value]
    return value


def tool_messages(
    reply: Reply,
    evidence: list,
    digits: int | None = None,
    view: Callable[[Any], Any] | None = None,
) -> list[dict]:
    """The assistant message with its tool calls and one tool message per evidence,
    for the next request of the same question. With `digits` the floats of a result
    are rounded and with `view` it is rewritten, for the model only; the evidence
    keeps the full values."""
    calls = [
        {
            "id": c["id"] or f"call_{n}",
            "type": "function",
            "function": {"name": c["name"], "arguments": json.dumps(c["arguments"])},
        }
        for n, c in enumerate(reply.tool_calls)
    ]
    messages = [{"role": "assistant", "content": reply.text, "tool_calls": calls}]
    for call_entry, item in zip(calls, evidence, strict=True):
        data = item.model_dump(mode="json")
        if digits is not None:
            data = rounded(data, digits)
        if view is not None:
            data = view(data)
        messages.append(
            {
                "role": "tool",
                "tool_call_id": call_entry["id"],
                "content": json.dumps(data, default=str),
            }
        )
    return messages


# --- tool choice evaluation -----------------------------------------------------


def tool_questions(
    path: Path = QUESTIONS_FILE, lock: dict | None = None
) -> ql.QuestionSet:
    lock = lock if lock is not None else contracts.read_lock()
    return ql.load_questions(
        path, set(lock["tools"]), classes=TOOL_CLASSES, kinds=TOOL_KINDS
    )


def questions_to_ask(question_set: ql.QuestionSet) -> tuple[list, str]:
    """All questions; the basis is final only when every question is approved."""
    questions = list(question_set.questions)
    approved = len(question_set.approved()) == len(questions)
    return questions, FINAL if approved else PROVISIONAL


def tool_outcome(question: ql.Question, reply: Reply, mode: str) -> ql.Outcome:
    called = [c["name"] for c in reply.tool_calls] if reply.status == OK else []
    right = bool(called) and called[0] == question.expected_unit_id
    return ql.Outcome(
        question_id=question.id,
        cls=question.cls,
        kind=question.kind,
        expected_unit_id=question.expected_unit_id,
        split=question.split,
        ranks={mode: 1 if right else None},
        served={mode: called[:8]},
        no_match={mode: reply.status == OK and not called},
        cohort=question.cohort,
    )


def call_row(question: ql.Question, replies: list[Reply]) -> dict:
    last = replies[-1]
    return {
        "question_id": question.id,
        "status": last.status,
        "attempts": len(replies),
        "latency_ms": last.latency_ms,
        "http_status": last.http_status,
        "error": last.error,
        "valid_arguments": all(c["valid_arguments"] for c in last.tool_calls),
        "prompt_tokens": last.prompt_tokens,
        "completion_tokens": last.completion_tokens,
    }


def evaluate_tools(
    config: dict,
    ref: ModelRef,
    questions: list,
    tools: list[dict],
    settings: Settings,
    *,
    seconds: float,
    post: Callable[..., Any] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> tuple[list, list[dict], bool]:
    """(outcomes, call rows, stopped): one request per question, without fallback;
    the evaluation stops when its time is used up."""
    outcomes, rows = [], []
    deadline = time.monotonic() + seconds
    for number, question in enumerate(questions, 1):
        if time.monotonic() > deadline:
            kc.show(f"  [{ref.name}] stopped after {number - 1} questions (time)")
            return outcomes, rows, True
        messages = [
            {"role": "system", "content": config["tool_prompt"]},
            {"role": "user", "content": question.text},
        ]
        replies = chat_with_retry(
            config, ref, messages, settings, tools=tools, post=post, sleep=sleep
        )
        outcomes.append(tool_outcome(question, replies[-1], ref.name))
        rows.append(call_row(question, replies))
        if number % PROGRESS_EVERY == 0 or number == len(questions):
            kc.show(f"  [{ref.name}] {number}/{len(questions)} questions")
    return outcomes, rows, False


def run_prefix(backend: str, model: str, split: str) -> str:
    return f"tools-{backend}-{_RUN_NAME.sub('_', model)}-{split}"


def tool_run_record(
    ref: ModelRef,
    split: str,
    outcomes: list,
    rows: list[dict],
    question_set: ql.QuestionSet,
    basis: str,
    stopped: bool,
) -> dict:
    now = datetime.now(UTC)
    return {
        "run_id": f"{run_prefix(ref.backend, ref.name, split)}-{now:%Y%m%dT%H%M%SZ}",
        "created": now.isoformat(timespec="seconds"),
        "model": ref.name,
        "backend": ref.backend,
        "split": split,
        "basis": basis,
        "stopped": stopped,
        "question_set": {
            "version": question_set.version,
            "hash": question_set.set_hash,
            "holdout_hash": question_set.holdout_hash,
            "questions": len(outcomes),
        },
        "metrics": ql.grouped(outcomes),
        "outcomes": [asdict(o) for o in outcomes],
        "calls": rows,
    }


def of_split(run: dict, split: str) -> dict:
    """The record limited to the questions of one split."""
    keep = {o["question_id"] for o in run["outcomes"] if o["split"] == split}
    outcomes = [o for o in run["outcomes"] if o["question_id"] in keep]
    return {
        **run,
        "run_id": run["run_id"].replace("-all-", f"-{split}-"),
        "split": split,
        "question_set": {**run["question_set"], "questions": len(outcomes)},
        "metrics": ql.grouped([ql.Outcome(**o) for o in outcomes]),
        "outcomes": outcomes,
        "calls": [r for r in run["calls"] if r["question_id"] in keep],
    }


def integrity_problems(run: dict) -> list[str]:
    problems = []
    failed = [r for r in run["calls"] if r["status"] != OK]
    if failed:
        problems.append(f"{len(failed)} of {len(run['calls'])} calls failed")
    if run["stopped"]:
        problems.append("the evaluation stopped before the last question")
    return problems


def latest_run(
    backend: str, model: str, split: str, runs_dir: Path = RUNS_DIR
) -> dict | None:
    found = sorted(runs_dir.glob(f"{run_prefix(backend, model, split)}-*.json"))
    return kc.read_json(found[-1]) if found else None


def save_run(run: dict, runs_dir: Path = RUNS_DIR) -> Path:
    path = runs_dir / f"{run['run_id']}.json"
    kc.write_json(path, run)
    return path


def gate(run: dict, previous: dict | None) -> list[dict]:
    """The checks of the knowledge gate on a holdout record of one model."""
    if not run["outcomes"]:
        detail = "; ".join(integrity_problems(run)) or "no question in the record"
        return [{"check": "questions answered", "passed": False, "detail": detail}]
    return ql.decide(run, previous, integrity_problems(run), mode=run["model"])


def summary(run: dict, checks: list[dict]) -> dict:
    total = run["metrics"]["all"].get(run["model"]) if run["outcomes"] else None
    total = total or {"positive": 0, "recall_1": 0, "negative": 0, "no_match": 0}
    times = [r["latency_ms"] for r in run["calls"] if r["status"] == OK]
    return {
        "model": run["model"],
        "backend": run["backend"],
        "run_id": run["run_id"],
        "questions": len(run["outcomes"]),
        "positive": total["positive"],
        "right_first_tool": total["recall_1"],
        "negative": total["negative"],
        "no_tool": total["no_match"],
        "failed_calls": sum(1 for r in run["calls"] if r["status"] != OK),
        "invalid_arguments": sum(1 for r in run["calls"] if not r["valid_arguments"]),
        "median_ms": int(statistics.median(times)) if times else None,
        "gate_passed": bool(checks) and all(c["passed"] is not False for c in checks),
    }


def _rate(count: int, total: int) -> float:
    return count / total if total else 0.0


def choose_models(summaries: list[dict], basis: str) -> dict:
    """The main and the fallback model among the hosted models (the rule of the
    module text)."""
    hosted = [s for s in summaries if s["backend"] == "hosted" and s["questions"]]

    def key(s: dict) -> tuple:
        return (
            not s["gate_passed"],
            -_rate(s["right_first_tool"], s["positive"]),
            -_rate(s["no_tool"], s["negative"]),
            s["failed_calls"],
            s["median_ms"] if s["median_ms"] is not None else float("inf"),
        )

    ranked = sorted(hosted, key=key)
    return {
        "basis": basis,
        "main": ranked[0]["model"] if ranked else None,
        "fallback": ranked[1]["model"] if len(ranked) > 1 else None,
        "main_passed_gate": bool(ranked) and ranked[0]["gate_passed"],
        "order": [s["model"] for s in ranked],
    }


# --- local backends -------------------------------------------------------------


def backend_env(backend: dict, library_dir: Path | None = None) -> dict[str, str]:
    env = {**os.environ, **{k: str(v) for k, v in backend.get("env", {}).items()}}
    if library_dir is not None:
        env["LD_LIBRARY_PATH"] = str(library_dir)
    return env


def download_archive(
    archive: dict, target: Path, seconds: float, get: Callable[..., Any]
) -> None:
    """Download the release archive and stop when its hash is not the pinned one."""
    deadline = time.monotonic() + seconds
    with get(archive["url"], stream=True, timeout=60) as response:
        response.raise_for_status()
        with target.open("wb") as handle:
            for block in response.iter_content(1024 * 1024):
                if time.monotonic() > deadline:
                    raise subprocess.TimeoutExpired("download", seconds)
                handle.write(block)
    with target.open("rb") as handle:
        found = hashlib.file_digest(handle, "sha256").hexdigest()
    if found != archive["sha256"]:
        raise ValueError(f"{target.name}: sha256 is {found}, not the pinned value")


def add_openmp_library(
    folder: Path, load: Callable[[str], Any] = ctypes.CDLL, roots: Iterable = ()
) -> None:
    """The server needs libgomp. When the system has none, link the copy that a
    Python package of the notebook ships."""
    try:
        load("libgomp.so.1")
        return
    except OSError:
        pass
    target = folder / "libgomp.so.1"
    for root in roots or sys.path:
        found = sorted(Path(root).glob("*.libs/libgomp*.so*"))
        if found and not target.exists():
            target.symlink_to(found[0])
            return


def install_backend(
    name: str,
    backend: dict,
    root: Path,
    seconds: float,
    *,
    run: Callable[..., Any] = subprocess.run,
    get: Callable[..., Any] | None = None,
) -> Path:
    """The server program of one backend: its release archive, checked and unpacked
    into a folder of its own, then started once with --version so that a missing
    library fails here."""
    folder = root / name
    binary = folder / backend["binary"]
    if not binary.is_file():
        folder.mkdir(parents=True, exist_ok=True)
        target = folder / backend["archive"]["url"].rsplit("/", 1)[-1]
        download_archive(backend["archive"], target, seconds, get or requests.get)
        with tarfile.open(target) as archive:
            archive.extractall(folder, filter="data")
    add_openmp_library(binary.parent)
    run(
        [str(binary), "--version"],
        check=True,
        timeout=60,
        env=backend_env(backend, binary.parent),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    return binary


def serve_arguments(backend: dict, model_path: str, served_name: str) -> list[str]:
    values = {"model": model_path, "name": served_name, "port": backend["port"]}
    return [str(item).format(**values) for item in backend["serve"]]


def start_server(
    binary: Path,
    backend: dict,
    model_path: str,
    served_name: str,
    log_path: Path,
    *,
    popen: Callable[..., Any] = subprocess.Popen,
) -> Any:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("w", encoding="utf-8") as log:
        return popen(
            [str(binary), *serve_arguments(backend, model_path, served_name)],
            stdout=log,
            stderr=subprocess.STDOUT,
            env=backend_env(backend, binary.parent),
        )


def wait_ready(
    backend: dict,
    process: Any,
    seconds: float,
    *,
    get: Callable[..., Any] | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> bool:
    """True when the server lists its models before the time is up; False when the
    process stopped or the time ran out."""
    get = get or requests.get
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if process.poll() is not None:
            return False
        try:
            if get(f"{base_url(backend)}/models", timeout=5).status_code == 200:
                return True
        except requests.RequestException:
            pass
        sleep(5)
    return False


def stop_server(process: Any) -> None:
    if process is None or process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=30)
    except subprocess.TimeoutExpired:
        process.kill()


def output_tail(text: str, lines: int = 15, chars: int = 2000) -> str:
    return cm.redact("\n".join(text.splitlines()[-lines:]))[-chars:]


ERROR_WORDS = ("error", "exception", "killed", "memory", "illegal", "unsupported")
EXCEPTION_LINE = re.compile(r"\b\w+(?:Error|Exception)(?::|$)")
COLOUR_CODE = re.compile(r"\x1b\[[0-9;]*m")


def log_text(path: Path) -> str:
    if not path.is_file():
        return ""
    return COLOUR_CODE.sub("", path.read_text(encoding="utf-8", errors="replace"))


def log_tail(path: Path) -> str:
    """The first lines that name an exception (the root cause) and the last lines.
    Warning lines are skipped; a log without an exception gives its error words."""
    lines = [ln for ln in log_text(path).splitlines() if "Warning:" not in ln]
    first = [ln for ln in lines if EXCEPTION_LINE.search(ln)] or [
        ln for ln in lines if any(w in ln.lower() for w in ERROR_WORDS)
    ]
    first = first[:6]
    tail = [ln for ln in lines[-4:] if ln not in first]
    return cm.redact("\n".join(ln[:300] for ln in [*first, *tail]))[:2000]


def evaluate_local(
    config: dict,
    name: str,
    model_path: str,
    questions: list,
    tools: list[dict],
    work_dir: Path,
) -> tuple[dict, tuple | None]:
    """Install, start and evaluate one local backend, then stop it. Never raises:
    (status row, (outcomes, call rows, stopped) or None)."""
    backend = config["backends"][name]
    limits = config["limits"]
    row: dict[str, Any] = {"backend": name, "status": FAILED, "step": "install"}
    process = None
    log_path = work_dir / f"{name}_server.log"
    started = time.monotonic()
    try:
        kc.show(f"  [{name}] install (at most {limits['install_seconds']} s)")
        binary = install_backend(name, backend, work_dir, limits["install_seconds"])
        row["install_seconds"] = int(time.monotonic() - started)
        row["step"] = "start"
        kc.show(f"  [{name}] installed in {row['install_seconds']} s; start the server")
        started = time.monotonic()
        served = config["local_model"]
        process = start_server(binary, backend, model_path, served, log_path)
        if not wait_ready(backend, process, limits["start_seconds"]):
            kc.show(output_tail(log_text(log_path), lines=60, chars=20000))
            row["detail"] = "the server did not start; " + log_tail(log_path)
            return row, None
        row["start_seconds"] = int(time.monotonic() - started)
        row["step"] = "evaluate"
        kc.show(
            f"  [{name}] ready in {row['start_seconds']} s; {len(questions)} questions"
        )
        ref = ModelRef("local", name, served)
        found = evaluate_tools(
            config,
            ref,
            questions,
            tools,
            Settings(),
            seconds=limits["local_evaluation_seconds"],
        )
        row["status"] = OK
        return row, found
    except subprocess.CalledProcessError as exc:
        output = output_tail(exc.output or "")
        kc.show(output)
        row["detail"] = safe_error(f"exit code {exc.returncode}: {output[-250:]}")
    except subprocess.TimeoutExpired:
        row["detail"] = "the step took too long"
    except Exception as exc:
        row["detail"] = safe_error(f"{type(exc).__name__}: {exc}")
    finally:
        stop_server(process)
    return row, None


# --- findings -------------------------------------------------------------------

FINDINGS_FILE = kc.ROOT / "src" / "findings" / "inference_findings" / "inference.md"
SUMMARY_HEADERS = [
    "model",
    "backend",
    "questions",
    "right first tool",
    "negatives without a tool",
    "failed calls",
    "invalid arguments",
    "median ms",
    "gate",
]


def summary_rows(summaries: list[dict]) -> list[list]:
    return [
        [
            s["model"],
            s["backend"],
            s["questions"],
            ql.share(s["right_first_tool"], s["positive"]),
            ql.share(s["no_tool"], s["negative"]),
            s["failed_calls"],
            s["invalid_arguments"],
            s["median_ms"] if s["median_ms"] is not None else "n/a",
            "pass" if s["gate_passed"] else "fail",
        ]
        for s in summaries
    ]


def class_rows(runs: list[dict]) -> list[list]:
    rows = []
    for run in runs:
        for group, by_mode in run["metrics"].items():
            if not group.startswith(("class:", "kind:")):
                continue
            m = by_mode[run["model"]]
            rows.append(
                [
                    run["model"],
                    group,
                    ql.share(m["recall_1"], m["positive"]),
                    ql.share(m["no_match"], m["negative"]),
                ]
            )
    return rows


def miss_rows(runs: list[dict]) -> list[list]:
    rows = []
    for run in runs:
        for o in run["outcomes"]:
            served = o["served"][run["model"]]
            if o["expected_unit_id"] and o["ranks"][run["model"]] is None:
                got = ", ".join(served[:3]) or "no tool"
                rows.append(
                    [run["model"], o["question_id"], o["expected_unit_id"], got]
                )
            if not o["expected_unit_id"] and not o["no_match"][run["model"]]:
                got = ", ".join(served[:3]) or "the call failed"
                rows.append([run["model"], o["question_id"], "no tool", got])
    return rows


def render_findings(record: dict) -> str:
    """The findings file of one notebook run: names, counts, rates and times only."""
    out = "# INFERENCE FINDINGS\n\n_Auto-generated by `databricks/inference.py`._\n\n"
    context = [
        ["run id", record["run_id"]],
        ["created", record["created"]],
        ["question set", record["question_set"]],
        ["basis", record["basis"]],
        ["environment", record.get("environment", "")],
    ]
    out += "## Run context\n\n" + ql.table(["item", "value"], context)
    hosted = [
        [h["model"], h["status"], h["latency_ms"], h["tool_call"], h["error"] or ""]
        for h in record["hosted"]
    ]
    out += "\n## Hosted model check\n\n" + ql.table(
        ["model", "status", "ms", "tool call", "error"], hosted
    )
    out += "\n## Tool choice on the holdout questions\n\n" + ql.table(
        SUMMARY_HEADERS, summary_rows(record["summaries"])
    )
    out += "\n## Tool choice per class and kind (all questions)\n\n" + ql.table(
        ["model", "group", "right first tool", "negatives without a tool"],
        class_rows(record["runs"]),
    )
    misses = miss_rows(record["holdout_runs"])
    out += "\n## Holdout misses\n\n" + (
        ql.table(["model", "question", "expected", "called (first 3)"], misses)
        if misses
        else "None.\n"
    )
    results = {True: "pass", False: "fail"}
    checks = [
        [model, c["check"], results.get(c["passed"], "n/a"), c["detail"]]
        for model, found in record["gates"].items()
        for c in found
    ]
    out += "\n## Gate checks\n\n" + ql.table(
        ["model", "check", "result", "detail"], checks
    )
    local = [
        [
            r["backend"],
            r["status"],
            r.get("step", ""),
            r.get("install_seconds", "n/a"),
            r.get("start_seconds", "n/a"),
            " ".join(str(r.get("detail", "")).replace("|", "/").split()),
        ]
        for r in record["local"]
    ]
    out += "\n## Local backends on the CPU\n\n" + ql.table(
        ["backend", "status", "last step", "install s", "start s", "detail"], local
    )
    choice = record["choice"]
    rows = [
        ["basis", choice["basis"]],
        ["main", choice["main"] or "none"],
        ["fallback", choice["fallback"] or "none"],
        ["main passed the gate", choice["main_passed_gate"]],
        ["order", ", ".join(choice["order"])],
        ["roles in inference.yml", record["configured"]],
    ]
    out += "\n## Model choice\n\n" + ql.table(["item", "value"], rows)
    return out


# --- the command ----------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--approver", default="", help="the name of the approver")
    kc.add_write_mode(parser)
    args = parser.parse_args(argv)
    question_set = tool_questions()
    waiting = [q.id for q in question_set.questions if q.status != "approved"]
    print(
        f"Tool questions: {len(question_set.questions)}, version "
        f"{question_set.version}, waiting for approval: {len(waiting)}"
    )
    if not waiting:
        return 0
    print("Waiting: " + ", ".join(waiting))
    if not args.dry_run:
        approver = ql.approver_name(args)
        if not approver:
            print("No name given, so no approval.")
            return 0
    if not kc.writing(args):
        return 0
    chosen = ql.approve_questions(question_set, approver)
    ql.save_questions(QUESTIONS_FILE, question_set)
    print(f"Approved {len(chosen)} question(s); version {question_set.version}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
