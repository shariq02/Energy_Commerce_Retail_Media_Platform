"""The question graph: route, specialists, combine, draft, check, answer.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: December 2026

One question runs through a LangGraph state graph (LangGraph only, no LangChain):

- route: a rule first. A question with a meaning word and no number word goes to the
  orchestrator, whose tool is the knowledge tool; a question with the words of one or
  more specialists goes to them. Metric names are taken out before the number words
  are looked for, so "classification change count" is not a number word. Only when
  the words decide nothing, the route model names the agents as JSON; a reply that
  names no listed agent ends the question.
- specialists: the agents of servers.yml, so a new ecosystem server brings its
  specialist. Each one gets the tools of its servers, its metrics with their filters
  and its own run context, so `invoke_tool` applies its grant, the call budget of the
  question and the call log. One model turn calls tools; a second turn writes a
  summary that cites each number with the id of its result, such as [E1].
- combine: the findings of several agents stand side by side, ordered by the last
  date of their results; they are never joined (no identity exists between
  ecosystems).
- draft: the answer model writes four sections from the summaries only.
- check: code finds every number of the draft in the results or the question (a
  rounded value counts, a share may be written as a percent) and every cited id among
  the results that worked. Then the check model, another model than the answer model,
  looks for a cause that the findings do not show. A failed check ends in "no
  grounded answer" through an interrupt, so a person can look at it.
- answer: the draft, then a line per result and a line per result whose trust is not
  pass, both written by code.

Every model call of the graph has the token limit of agent.yml; a reply that stops at
the limit before any text is named as such. While a question runs, one status line
with a spinner names the current step in plain words; it disappears when the answer
comes, and one line gives the time, the agents and the tool calls. The state of a
question is kept in memory (the checkpointer that the interrupt needs). One line per
question goes to logs/agent_runs/ (not tracked): the trace id of the tool call log,
a hash of the question (the text is not stored), the route, the prompt versions, the
results with their error messages, the check, the model calls, the tokens and the
time of each step.

The command has no options. It runs the tool contract check first (a lock that is
only behind the code is written after y or yes), then the prompt check (agent.yml
against prompts.lock.json, written the same way), and stops at the first error. Then
it asks for a question; `guide` leads to one through area, topic and kind of
question (at most a page of choices per screen, a word searches, b goes back, h goes
home, x leaves the guide). e, x, exit, quit, an empty line or Ctrl+C ends the run.

Usage (repository root):
    python -m ai.agent
"""

from __future__ import annotations

import itertools
import json
import math
import re
import sys
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import Any, TypedDict

import anyio
import yaml
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

from ai import inference as inf
from ai.knowledge import corpus as kc
from ai.mcp_servers import access, contracts
from ai.mcp_servers import invoke as iv
from ai.tools import analytics as an
from ai.tools import common as cm

CONFIG = Path(__file__).with_name("agent.yml")
PROMPT_LOCK = Path(__file__).with_name("prompts.lock.json")
RUNS_DIR = iv.REPO_ROOT / "logs" / "agent_runs"
PROMPTS = ("route", "specialist", "summary", "answer", "check")
SETTING_KEYS = (
    "orchestrator",
    "guardrail",
    "max_tokens",
    "guide",
    "meaning_terms",
    "number_terms",
    "prompts",
)
LOCK_FORMAT = 1
NO_ANSWER = "no grounded answer"
EXIT_WORDS = ("e", "x", "exit", "quit")
# ASCII, so every console code page can print it
SPINNER = "|/-\\"
STATUS_WIDTH = 76
# a digit that is not part of a name such as ga4 or rees46
_DIGIT = re.compile(r"(?<![A-Za-z_])\d")
_DATE = re.compile(r"\b\d{4}-\d{2}-\d{2}(?:[T ][\d:.]+(?:Z|[+-]\d{2}:?\d{2})?)?")
_NUMBER = re.compile(r"(?<![\w.])[-+]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?%?(?!\w)")
_CITED = re.compile(r"\[E(\d+)\]")
_LIST_MARK = re.compile(r"^\s*\d+[.)]\s", re.MULTILINE)


# --- settings and prompts -------------------------------------------------------


def load_settings(path: Path = CONFIG) -> dict:
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    missing = [key for key in SETTING_KEYS if key not in data]
    missing += [f"prompts.{n}" for n in PROMPTS if n not in data.get("prompts", {})]
    if missing:
        raise ValueError(f"{path.name}: missing {missing}")
    for name in PROMPTS:
        entry = data["prompts"][name]
        if not isinstance(entry.get("version"), int) or not entry.get("text"):
            raise ValueError(f"{path.name}: prompt {name} needs a version and a text")
    return data


def agent_config(config: dict, settings: dict) -> dict:
    """The inference config with the token limit of the graph."""
    limits = {**config["limits"], "max_tokens": settings["max_tokens"]}
    return {**config, "limits": limits}


def prompt_hashes(settings: dict) -> dict[str, dict]:
    return {
        name: {
            "version": settings["prompts"][name]["version"],
            "sha256": kc.sha256_text(settings["prompts"][name]["text"]),
        }
        for name in PROMPTS
    }


def prompt_problems(settings: dict, lock: dict) -> tuple[list[str], list[str]]:
    """(errors, pending) of the prompts against the lock: a changed text needs a
    higher version and a last change of that version; pending waits for the lock."""
    errors: list[str] = []
    pending: list[str] = []
    old = lock.get("prompts", {})
    for name, now in prompt_hashes(settings).items():
        changes = settings["prompts"][name].get("changes") or []
        if not changes or changes[-1].get("version") != now["version"]:
            errors.append(f"{name}: the last change must be version {now['version']}")
        before = old.get(name)
        if before is None:
            pending.append(f"{name}: new prompt, version {now['version']}")
        elif before["sha256"] == now["sha256"]:
            if before["version"] != now["version"]:
                errors.append(f"{name}: the version changed, the text did not")
        elif now["version"] <= before["version"]:
            errors.append(f"{name}: the text changed; bump the version")
        else:
            pending.append(f"{name}: version {before['version']} to {now['version']}")
    return errors, pending


def lock_prompts(settings: dict, ask: Callable[[str], str] = kc.ask) -> int:
    """Print the prompt check; write the lock after y or yes when only it is behind."""
    errors, pending = prompt_problems(settings, kc.read_json(PROMPT_LOCK, {}))
    for text in errors:
        print("ERROR  ", text)
    for text in pending:
        print("PENDING", text)
    if errors:
        print("STOP: nothing written; fix the errors above")
        return 1
    if not pending:
        print(f"OK: the prompts match {PROMPT_LOCK.name}")
        return 0
    if not kc.is_yes(ask(f"Write {PROMPT_LOCK.name}? Answer y or yes: ")):
        print("nothing written")
        return 1
    kc.write_json(
        PROMPT_LOCK, {"format": LOCK_FORMAT, "prompts": prompt_hashes(settings)}
    )
    print(f"written {PROMPT_LOCK}")
    return 0


# --- the agents, from servers.yml -----------------------------------------------


def words(name: str) -> str:
    return name.replace("_", " ")


@dataclass(frozen=True)
class Member:
    agent: str
    servers: tuple[str, ...]
    terms: tuple[str, ...]
    metrics: tuple[str, ...]
    about: str


def metric_list(metrics: Mapping[str, Any]) -> str:
    """Each metric with its filters, for the prompts of the specialist and the route."""
    return ", ".join(
        f"{key} (filters: {', '.join(metric.dimensions) or 'none'})"
        for key, metric in metrics.items()
    )


def load_team(
    settings: dict,
    scopes: Mapping[str, cm.ServerScope] | None = None,
    bindings: Mapping[str, Mapping[str, Any]] | None = None,
) -> dict[str, Member]:
    """Agent -> member, for every agent of servers.yml but the guardrail: its servers,
    its route words (the route terms of its servers and the metric keys of their
    ecosystem), its metric names in words and its tools and metrics for the prompts."""
    scopes = scopes if scopes is not None else cm.load_scopes()
    bindings = bindings if bindings is not None else an.BINDINGS
    agents = list(dict.fromkeys(a for s in scopes.values() for a in s.allowed_agents))
    for role in ("orchestrator", "guardrail"):
        if settings[role] not in agents:
            raise ValueError(
                f"agent.yml: {role} {settings[role]} is not in servers.yml"
            )
    team = {}
    for agent in agents:
        if agent == settings["guardrail"]:
            continue
        servers = tuple(n for n, s in scopes.items() if agent in s.allowed_agents)
        metrics: list[str] = []
        terms: list[str] = []
        about: list[str] = []
        for name in servers:
            scope = scopes[name]
            found = bindings.get(scope.ecosystem, {})
            metrics += [words(key) for key in found]
            terms += scope.route_terms
            if scope.tools:
                listed = f"{name} ({', '.join(scope.tools)})"
                about.append(
                    f"{listed}; metrics {metric_list(found)}" if found else listed
                )
        team[agent] = Member(
            agent=agent,
            servers=servers,
            terms=tuple(dict.fromkeys(t.lower() for t in [*terms, *metrics])),
            metrics=tuple(metrics),
            about="; ".join(about),
        )
    return team


def has_term(text: str, term: str) -> bool:
    return re.search(rf"(?<!\w){re.escape(term)}(?!\w)", text) is not None


def rule_route(question: str, team: Mapping[str, Member], settings: dict) -> list[str]:
    """The agents by the words of the question; empty when the words decide nothing.
    A meaning question goes to the orchestrator, a number question to the data."""
    text = " ".join(question.lower().split())
    plain = text
    for member in team.values():
        for name in member.metrics:
            plain = re.sub(rf"(?<!\w){re.escape(name)}(?!\w)", " ", plain)
    meaning = any(has_term(text, t) for t in settings["meaning_terms"])
    number = bool(_DIGIT.search(plain)) or any(
        has_term(plain, t) for t in settings["number_terms"]
    )
    if meaning and not number:
        return [settings["orchestrator"]]
    return [
        member.agent
        for member in team.values()
        if member.agent != settings["orchestrator"]
        and any(has_term(text, t) for t in member.terms)
    ]


def json_reply(text: str) -> dict | None:
    """The JSON object of a model reply (the text may surround it), or None."""
    start, end = text.find("{"), text.rfind("}")
    if start < 0 or end < start:
        return None
    try:
        found = json.loads(text[start : end + 1])
    except ValueError:
        return None
    return found if isinstance(found, dict) else None


# --- one question ---------------------------------------------------------------


def show_status(text: str) -> None:
    """The status line, written again in place; an empty text clears it."""
    sys.stdout.write("\r" + " " * STATUS_WIDTH + "\r" + text[:STATUS_WIDTH])
    sys.stdout.flush()


def area_words(agent: str, settings: dict) -> str:
    """What an agent reads, in words for the status line."""
    if agent == settings["orchestrator"]:
        return "knowledge base"
    return f"{words(agent.removesuffix('_specialist'))} data"


@dataclass
class Runtime:
    """What the nodes of one question share; nothing of it goes into the state."""

    config: dict
    settings: dict
    model_settings: inf.Settings
    team: dict[str, Member]
    lock: dict
    values: Mapping[str, str] | None = None
    trace_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    budget: iv.CallBudget = field(default_factory=iv.CallBudget)
    post: Callable[..., Any] | None = None
    opener: Any = iv.stdio_opener
    log_dir: Path = iv.LOG_DIR
    say: Callable[[str], None] = show_status
    calls: list[dict] = field(default_factory=list)
    steps: list[dict] = field(default_factory=list)

    def prompt(self, name: str) -> str:
        return self.settings["prompts"][name]["text"]

    async def timed(self, label: str, work: Callable[[], Awaitable[Any]]) -> Any:
        """Run the work under the status line (spinner, step, seconds); the line is
        cleared at the end and the time of the step goes to the record."""
        started = time.monotonic()

        async def tick() -> None:
            for turn in itertools.count():
                spent = time.monotonic() - started
                frame = SPINNER[turn % len(SPINNER)]
                self.say(f"  {frame} {label} ... {spent:.0f} s")
                await anyio.sleep(0.25)

        async with anyio.create_task_group() as group:
            group.start_soon(tick)
            try:
                return await work()
            finally:
                group.cancel_scope.cancel()
                self.say("")
                seconds = round(time.monotonic() - started, 1)
                self.steps.append({"step": label, "seconds": seconds})

    async def ask(
        self, task: str, label: str, messages: list[dict], tools: list | None = None
    ) -> inf.Reply:
        """The last reply of the fallback chain of the role of the task."""
        role = inf.route(self.config, task)
        work = partial(
            inf.call,
            self.config,
            role,
            messages,
            self.model_settings,
            tools=tools,
            post=self.post,
        )
        replies = await self.timed(label, lambda: anyio.to_thread.run_sync(work))
        self.calls += [
            {
                "task": task,
                "model": r.model,
                "status": r.status,
                "finish_reason": r.finish_reason,
                "prompt_tokens": r.prompt_tokens,
                "completion_tokens": r.completion_tokens,
            }
            for r in replies
        ]
        return replies[-1]

    def no_text(self, reply: inf.Reply, who: str) -> str:
        """Why a reply has no text."""
        if reply.status != inf.OK:
            return f"{who} failed: {reply.error}"
        if reply.finish_reason == "length":
            limit = self.config["limits"]["max_tokens"]
            return f"{who} reached its limit of {limit} tokens before it wrote text"
        return f"{who} gave no text"


class State(TypedDict, total=False):
    question: str
    agents: list[str]
    route: str
    findings: list[dict]
    evidence: list[dict]
    draft: str
    problems: list[str]
    answer: str


async def model_route(rt: Runtime, question: str) -> list[str]:
    listed = "\n".join(
        f"- {m.agent}: {m.about or 'no tools'}" for m in rt.team.values()
    )
    messages = [
        {"role": "system", "content": rt.prompt("route")},
        {"role": "user", "content": f"Question: {question}\n\nAgents:\n{listed}"},
    ]
    reply = await rt.ask("route", "Choosing the data", messages)
    found = json_reply(reply.text) if reply.status == inf.OK else None
    names = found.get("agents") if found else None
    if not isinstance(names, list):
        return []
    return [name for name in dict.fromkeys(map(str, names)) if name in rt.team]


def evidence_row(number: int, agent: str, item: iv.ToolEvidence) -> dict:
    data = item.data or {}
    message = ""
    if item.error:
        message = item.error.message
        if item.error.hint:
            message += f" ({item.error.hint})"
    return {
        "id": f"E{number}",
        "agent": agent,
        "tool": item.tool,
        "status": item.status,
        "metric_key": data.get("metric_key"),
        "as_of": item.as_of,
        "source_tables": list(data.get("source_tables") or []),
        "trust": item.trust.model_dump() if item.trust else None,
        "error": item.error.code if item.error else None,
        "message": message,
        "data": data,
    }


async def run_specialist(
    rt: Runtime, agent: str, question: str, evidence: list[dict]
) -> dict:
    """The finding of one agent; its results are added to `evidence`."""
    member = rt.team[agent]
    messages = [
        {"role": "system", "content": rt.prompt("specialist")},
        {
            "role": "user",
            "content": (
                f"Agent: {agent}\nData: {member.about or 'none'}\n\n"
                f"Question: {question}"
            ),
        },
    ]
    tools = inf.tool_specs(rt.lock, member.servers)
    area = area_words(agent, rt.settings)
    reply = await rt.ask("tool_choice", f"Choosing the {area}", messages, tools or None)
    finding: dict = {"agent": agent, "summary": "", "results": []}
    if reply.status != inf.OK:
        finding["error"] = rt.no_text(reply, agent)
        return finding
    if not reply.tool_calls:
        finding["summary"] = reply.text.strip()
        if not finding["summary"]:
            finding["error"] = rt.no_text(reply, agent)
        return finding

    async def call_tools() -> list:
        async with iv.RunContext(
            agent,
            trace_id=rt.trace_id,
            budget=rt.budget,
            values=rt.values,
            opener=rt.opener,
            log_dir=rt.log_dir,
            lock=rt.lock,
        ) as ctx:
            return await inf.run_tool_calls(reply, ctx)

    found = await rt.timed(f"Reading the {area}", call_tools)
    for item in found:
        evidence.append(evidence_row(len(evidence) + 1, agent, item))
        finding["results"].append(evidence[-1]["id"])
    listing = "\n".join(
        f"[{rid}] {item.tool}: {item.status}"
        for rid, item in zip(finding["results"], found, strict=True)
    )
    follow = [
        *messages,
        *inf.tool_messages(reply, found),
        {"role": "user", "content": f"{rt.prompt('summary')}\n\nResults:\n{listing}"},
    ]
    summary = await rt.ask("tool_choice", f"Summing up the {area}", follow)
    finding["summary"] = summary.text.strip() if summary.status == inf.OK else ""
    if not finding["summary"]:
        finding["error"] = rt.no_text(summary, agent)
    return finding


def findings_text(findings: list[dict]) -> str:
    return "\n\n".join(
        f"Finding of {f['agent']}:\n{f['summary'] or 'no finding'}" for f in findings
    )


# --- the check ------------------------------------------------------------------


def numbers_in(value: Any) -> set[float]:
    """Every number of a value: the numbers, and the numbers inside its texts."""
    found: set[float] = set()
    if isinstance(value, bool) or value is None:
        return found
    if isinstance(value, int | float):
        found.add(abs(float(value)))
    elif isinstance(value, str):
        for written in _NUMBER.findall(value):
            found.add(abs(float(written.rstrip("%").replace(",", ""))))
    elif isinstance(value, Mapping):
        for item in value.values():
            found |= numbers_in(item)
    elif isinstance(value, list | tuple):
        for item in value:
            found |= numbers_in(item)
    return found


def number_matches(written: str, found: set[float]) -> bool:
    """True when the written number is a value of `found` rounded to the decimals it
    shows; a percent may also be a share (12.5% = 0.125)."""
    plain = written.rstrip("%").replace(",", "").lstrip("+-")
    value = float(plain)
    tolerance = 0.5 * 10 ** -len(plain.partition(".")[2]) + 1e-9
    targets = [(value, tolerance)]
    if written.endswith("%"):
        targets.append((value / 100, tolerance / 100))
    return any(abs(f - t) <= tol for f in found for t, tol in targets)


def check_numbers(draft: str, evidence: list[dict], question: str) -> list[str]:
    found = numbers_in(question)
    for item in evidence:
        if item["status"] == "ok":
            found |= numbers_in(item["data"])
    text = _LIST_MARK.sub(" ", _DATE.sub(" ", _CITED.sub(" ", draft)))
    missing = [w for w in _NUMBER.findall(text) if not number_matches(w, found)]
    return [f"the number {w} is in no result" for w in dict.fromkeys(missing)]


def check_citations(draft: str, evidence: list[dict]) -> list[str]:
    worked = {item["id"] for item in evidence if item["status"] == "ok"}
    cited = dict.fromkeys(f"E{n}" for n in _CITED.findall(draft))
    return [
        f"[{rid}] is not a result that worked" for rid in cited if rid not in worked
    ]


async def check_causes(rt: Runtime, state: State) -> list[str]:
    messages = [
        {"role": "system", "content": rt.prompt("check")},
        {
            "role": "user",
            "content": (
                f"{findings_text(state['findings'])}\n\nAnswer:\n{state['draft']}"
            ),
        },
    ]
    reply = await rt.ask("check", "Checking the answer", messages)
    if reply.status != inf.OK or not reply.text.strip():
        return [rt.no_text(reply, "the check model")]
    found = json_reply(reply.text)
    if found is None or not isinstance(found.get("unsupported_cause"), bool):
        return ["the cause check gave no valid reply"]
    if not found["unsupported_cause"]:
        return []
    sentences = [str(s) for s in found.get("sentences") or []][:3]
    return [f"a cause the findings do not show: {s}" for s in sentences] or [
        "the answer states a cause the findings do not show"
    ]


# --- the answer -----------------------------------------------------------------


def result_line(item: dict) -> str:
    parts = [f"[{item['id']}] {item['tool']} by {item['agent']}: {item['status']}"]
    if item["as_of"]:
        parts.append(f"as of {item['as_of']}")
    if item["source_tables"]:
        parts.append(f"from {', '.join(item['source_tables'])}")
    if item["error"]:
        parts.append(f"error {item['error']}: {item['message']}")
    return ", ".join(parts)


def trust_line(item: dict) -> str:
    trust = item["trust"]
    name = item["metric_key"] or item["tool"]
    text = f"[{item['id']}] {name}: trust {trust['status']}"
    if trust.get("failed_checks"):
        text += f", failed checks {', '.join(trust['failed_checks'])}"
    return text


def final_answer(draft: str, evidence: list[dict]) -> str:
    lines = [draft]
    if evidence:
        lines += ["", "Results:", *(result_line(item) for item in evidence)]
    doubtful = [e for e in evidence if e["trust"] and e["trust"]["status"] != "pass"]
    if doubtful:
        lines += ["", "Data trust:", *(trust_line(item) for item in doubtful)]
    return "\n".join(lines)


def refusal(problems: list[str], evidence: list[dict]) -> str:
    """The text of a question without a grounded answer: why, and the failed calls."""
    failed = [result_line(item) for item in evidence if item["status"] != "ok"]
    lines = [f"{NO_ANSWER}: {'; '.join(problems) or 'the check failed'}"]
    if failed:
        lines += ["Failed tool calls:", *failed]
    return "\n".join(lines)


# --- the graph ------------------------------------------------------------------


def build_graph(rt: Runtime) -> Any:
    """The compiled graph of one question; the node names differ from the state
    keys, as LangGraph requires."""

    async def route_question(state: State) -> dict:
        agents = rule_route(state["question"], rt.team, rt.settings)
        how = "rule"
        if not agents:
            agents, how = await model_route(rt, state["question"]), "model"
        problems = [] if agents else ["the question fits no agent"]
        return {"agents": agents, "route": how, "problems": problems}

    async def ask_specialists(state: State) -> dict:
        evidence: list[dict] = []
        findings = [
            await run_specialist(rt, agent, state["question"], evidence)
            for agent in state["agents"]
        ]
        problems = []
        if not any(f["summary"] for f in findings):
            problems = [f["error"] for f in findings if f.get("error")]
            problems = problems or ["no agent answered"]
        return {"findings": findings, "evidence": evidence, "problems": problems}

    def combine_findings(state: State) -> dict:
        last = {item["id"]: item["as_of"] or "" for item in state["evidence"]}

        def newest(finding: dict) -> str:
            return max((last[rid] for rid in finding["results"]), default="")

        return {"findings": sorted(state["findings"], key=newest)}

    async def write_draft(state: State) -> dict:
        messages = [
            {"role": "system", "content": rt.prompt("answer")},
            {
                "role": "user",
                "content": (
                    f"Question: {state['question']}\n\n"
                    f"{findings_text(state['findings'])}"
                ),
            },
        ]
        reply = await rt.ask("answer", "Writing the answer", messages)
        if reply.status != inf.OK or not reply.text.strip():
            return {"draft": "", "problems": [rt.no_text(reply, "the answer model")]}
        return {"draft": reply.text.strip(), "problems": []}

    async def check_draft(state: State) -> dict:
        if state.get("problems"):
            return {}
        problems = check_numbers(state["draft"], state["evidence"], state["question"])
        problems += check_citations(state["draft"], state["evidence"])
        if not problems:
            problems = await check_causes(rt, state)
        return {"problems": problems}

    def write_answer(state: State) -> dict:
        return {"answer": final_answer(state["draft"], state["evidence"])}

    def no_grounded_answer(state: State) -> dict:
        problems = state.get("problems") or []
        interrupt({"reason": NO_ANSWER, "problems": problems})
        return {"answer": refusal(problems, state.get("evidence") or [])}

    def after_route(state: State) -> str:
        return "no_grounded_answer" if state["problems"] else "ask_specialists"

    def after_specialists(state: State) -> str:
        if state["problems"]:
            return "no_grounded_answer"
        return "combine_findings" if len(state["findings"]) > 1 else "write_draft"

    def after_check(state: State) -> str:
        return "no_grounded_answer" if state["problems"] else "write_answer"

    graph = StateGraph(State)
    for node in (
        route_question,
        ask_specialists,
        combine_findings,
        write_draft,
        check_draft,
        write_answer,
        no_grounded_answer,
    ):
        graph.add_node(node.__name__, node)
    graph.add_edge(START, "route_question")
    graph.add_conditional_edges(
        "route_question", after_route, ["ask_specialists", "no_grounded_answer"]
    )
    graph.add_conditional_edges(
        "ask_specialists",
        after_specialists,
        ["combine_findings", "write_draft", "no_grounded_answer"],
    )
    graph.add_edge("combine_findings", "write_draft")
    graph.add_edge("write_draft", "check_draft")
    graph.add_conditional_edges(
        "check_draft", after_check, ["write_answer", "no_grounded_answer"]
    )
    graph.add_edge("write_answer", END)
    graph.add_edge("no_grounded_answer", END)
    return graph.compile(checkpointer=InMemorySaver())


def run_record(rt: Runtime, question: str, values: dict, grounded: bool) -> dict:
    def total(key: str) -> int:
        return sum(call[key] or 0 for call in rt.calls)

    return {
        "trace_id": rt.trace_id,
        "timestamp": iv.now(),
        "question_hash": kc.sha256_text(question),
        "route": values.get("route"),
        "agents": values.get("agents", []),
        "prompt_versions": {n: rt.settings["prompts"][n]["version"] for n in PROMPTS},
        "results": [
            {
                "id": item["id"],
                "agent": item["agent"],
                "tool": item["tool"],
                "status": item["status"],
                "error": item["error"],
                "message": item["message"],
                "trust": (item["trust"] or {}).get("status"),
            }
            for item in values.get("evidence", [])
        ],
        "grounded": grounded,
        "problems": values.get("problems", []),
        "model_calls": rt.calls,
        "prompt_tokens": total("prompt_tokens"),
        "completion_tokens": total("completion_tokens"),
        "steps": rt.steps,
    }


def summary_line(record: dict, seconds: float) -> str:
    """The line under an answer: the time, the agents and the tool calls."""
    done = "answered" if record["grounded"] else "stopped"
    agents, calls = len(record["agents"]), len(record["results"])
    return f"{done} in {seconds:.0f} s, {agents} agent(s), {calls} tool call(s)"


async def run_question(rt: Runtime, question: str) -> dict:
    """{answer, grounded, record} of one question."""
    graph = build_graph(rt)
    thread = {"configurable": {"thread_id": rt.trace_id}}
    await graph.ainvoke({"question": question}, thread)
    snapshot = await graph.aget_state(thread)
    values = dict(snapshot.values)
    # a graph that waits at the interrupt has a next node
    grounded = not snapshot.next and not values.get("problems")
    if grounded:
        answer = values.get("answer") or ""
    else:
        answer = refusal(values.get("problems") or [], values.get("evidence") or [])
    return {
        "answer": answer,
        "grounded": grounded,
        "record": run_record(rt, question, values, grounded),
    }


def write_record(record: dict, directory: Path = RUNS_DIR) -> Path:
    """Append one line to the file of the day; returns the file."""
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"agent_runs_{record['timestamp'][:10]}.jsonl"
    with path.open("a", encoding="utf-8") as handle:
        handle.write(cm.redact(iv.canonical(record)) + "\n")
    return path


# --- the guided question --------------------------------------------------------

BACK, HOME, LEAVE = "b", "h", "x"


@dataclass(frozen=True)
class Area:
    name: str
    metrics: Mapping[str, Any]
    tools: tuple[str, ...]


def choose(
    title: str,
    items: list[str],
    ask: Callable[[str], str],
    say: Callable[[str], None],
    page_size: int,
) -> int | str:
    """The index of the chosen item, or b, h or x. A list longer than a page gets
    pages (n, p); a word that is no command keeps the items that contain it, and b
    first clears such a search."""
    shown, query, page = list(range(len(items))), "", 0
    while True:
        pages = max(1, math.ceil(len(shown) / page_size))
        window = shown[page * page_size : (page + 1) * page_size]
        head = title + (f' matching "{query}"' if query else "")
        say(f"\n{head}" + (f"   page {page + 1} of {pages}" if pages > 1 else ""))
        for number, index in enumerate(window, 1):
            say(f"  {number} {items[index]}")
        keys = ["number", "a word to search"]
        keys += ["n next page"] if page + 1 < pages else []
        keys += ["p previous page"] if page > 0 else []
        say(", ".join([*keys, "b back", "h home", "x exit"]))
        answer = ask("> ").strip().lower()
        if answer == BACK and query:
            shown, query, page = list(range(len(items))), "", 0
        elif answer in (BACK, HOME, LEAVE):
            return answer
        elif answer == "n" and page + 1 < pages:
            page += 1
        elif answer == "p" and page > 0:
            page -= 1
        elif answer.isdigit() and 1 <= int(answer) <= len(window):
            return window[int(answer) - 1]
        elif answer:
            found = [i for i, item in enumerate(items) if answer in item.lower()]
            if found:
                shown, query, page = found, answer, 0
            else:
                say(f'nothing matches "{answer}"')


class Guide:
    """Area, topic, kind of question and question, from the registry. The path of
    choices stays between questions, so after an answer the guide opens on the
    screen the question came from."""

    def __init__(self, settings: dict, areas: list[Area]) -> None:
        self.settings = settings["guide"]
        self.areas = areas
        self.path: list[int] = []

    @classmethod
    def from_registry(
        cls, settings: dict, scopes: Mapping[str, cm.ServerScope] | None = None
    ) -> Guide:
        scopes = scopes if scopes is not None else cm.load_scopes()
        areas = [Area(eco, d.metrics, ()) for eco, d in an.DOMAINS.items()]
        for server, name in settings["guide"]["areas"].items():
            tools = tuple(
                t for t in scopes[server].tools if t in settings["guide"]["tools"]
            )
            areas.append(Area(name, {}, tools))
        return cls(settings, areas)

    def topics(self, area: Area) -> list[str]:
        if area.metrics:
            return [f"{words(k)} ({m.unit})" for k, m in area.metrics.items()]
        return [self.settings["tools"][tool]["label"] for tool in area.tools]

    def kinds(self, metric: Any) -> list[tuple[str, str]]:
        """(label, question) of each kind of question about one metric."""
        first = words(metric.dimensions[0]) if metric.dimensions else ""
        found = []
        group = self.settings["dated" if metric.dated else "grouped"]
        for item in [*group, *self.settings["every"]]:
            text = item["question"]
            if not metric.dated:
                text = item.get("undated", text)
            if "{filter}" in text and not first:
                continue
            found.append(
                (
                    item["label"].format(filter=first),
                    text.format(metric=words(metric.key), filter=first),
                )
            )
        return found

    def screen(self) -> tuple[str, list[str], str | None]:
        """(path line, choices, question) of the current step; the question is set
        when the path ends at one."""
        path = self.path
        if not path:
            return "areas", [a.name for a in self.areas], None
        area = self.areas[path[0]]
        if len(path) == 1:
            return f"{area.name} > topics", self.topics(area), None
        if not area.metrics:
            tool = area.tools[path[1]]
            question = self.settings["tools"][tool]["question"]
            return f"{area.name} > {self.topics(area)[path[1]]}", [], question
        key = list(area.metrics)[path[1]]
        kinds = self.kinds(area.metrics[key])
        if len(path) == 2:
            return f"{area.name} > {words(key)}", [k for k, _ in kinds], None
        label, question = kinds[path[2]]
        return f"{area.name} > {words(key)} > {label}", [], question

    def run(self, ask: Callable[[str], str], say: Callable[[str], None]) -> str | None:
        """The question to ask, or None when the guide is left."""
        while True:
            title, items, question = self.screen()
            if question is None:
                picked = choose(title, items, ask, say, self.settings["page_size"])
            else:
                say(f"\n{title}\nQuestion: {question}")
                picked = ask("1 ask it, 2 change the words, b back, h home, x exit > ")
                picked = picked.strip().lower()
                if picked in ("1", "2"):
                    if picked == "2":
                        question = ask("Your question: ").strip() or question
                    self.path.pop()
                    return question
            if picked == LEAVE:
                self.path = []
                return None
            if picked == HOME:
                self.path = []
            elif picked == BACK:
                if self.path:
                    self.path.pop()
            elif isinstance(picked, int):
                self.path.append(picked)


# --- the command ----------------------------------------------------------------


def main(ask: Callable[[str], str] = kc.ask) -> int:
    """The tool lock, the prompt lock, then one question after the other."""
    settings = load_settings()
    print("== tool contracts", flush=True)
    if contracts.main(ask) != 0:
        return 1
    print("== prompts", flush=True)
    if lock_prompts(settings, ask) != 0:
        return 1
    values = access.load_values()
    try:
        model_settings = inf.hosted_settings(values)
    except RuntimeError as exc:
        print(f"STOP: {exc}")
        return 1
    config = agent_config(inf.load_config(), settings)
    team, lock = load_team(settings), contracts.read_lock()
    guide = Guide.from_registry(settings)
    asked = grounded = 0
    guided = False
    print("\nType a question, guide for a guided question, or exit.")
    try:
        while True:
            if guided:
                question = guide.run(ask, print)
                if question is None:
                    guided = False
                    continue
            else:
                question = ask("\nQuestion (guide, exit): ").strip()
                if not question or question.lower() in EXIT_WORDS:
                    break
                if question.lower() == "guide":
                    guided = True
                    continue
            rt = Runtime(
                config=config,
                settings=settings,
                model_settings=model_settings,
                team=team,
                lock=lock,
                values=values,
            )
            started = time.monotonic()
            result = anyio.run(run_question, rt, question)
            spent = time.monotonic() - started
            print(f"\n{result['answer']}")
            path = write_record(result["record"])
            print(f"\n{summary_line(result['record'], spent)}")
            print(f"trace {rt.trace_id}; record {path.relative_to(iv.REPO_ROOT)}")
            asked += 1
            grounded += result["grounded"]
    except KeyboardInterrupt:
        print("\nstopped")
    print(f"{asked} question(s), {grounded} with a grounded answer")
    return 0


if __name__ == "__main__":
    sys.exit(main())
