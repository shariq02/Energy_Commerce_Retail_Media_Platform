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
  names no listed agent ends the question. A guided question comes with its agent,
  its one tool and the arguments, so it skips the route and code calls the tool;
  no model chooses.
- specialists: the agents of servers.yml, so a new ecosystem server brings its
  specialist. Each one gets the tools of its servers, its metrics with their filters
  and its own run context, so `invoke_tool` applies its grant, the call budget of the
  question and the call log. One model turn calls tools; a second turn writes a
  summary that cites each number with the id of its result, such as [E1]. For the
  models, the floats of a result are rounded (`round_digits`), shares and relative
  changes are percents and timestamps are cut to the minute; the check and the record
  use the full values. A result with more rows than `long_list_rows` is printed by
  code below the answer.
- combine: the findings of several agents stand side by side, ordered by the last
  date of their results; they are never joined (no identity exists between
  ecosystems).
- draft: the answer model writes plain English from the summaries only: a direct
  answer, the key numbers, and a correlation or a possible explanation only when the
  findings hold one.
- check: code finds every number of the draft in the results or the question (a
  rounded value counts, a share may be written as a percent), every cited id among
  the results that worked and every name with an underscore in the results or the
  question; a question whose results hold no row fails. Then the check model, another
  model than the answer model, looks for a cause that the findings do not show and
  for an answer that says the data does not hold what was asked. A failed check ends
  in "no grounded answer" through an interrupt, so a person can look at it.
- answer: the draft, then one line per source written by code: the metric in words,
  the date of its data (a timestamp cut to the minute), its table and its trust.

Every model call of the graph has the token limit of agent.yml. The summary and the
answer go to a model that does not reason (the `summary` and `answer` rules of
inference.yml); a reply that stops at the limit before any text goes on to the next
model of the chain, and when the last one stops too, it is named as such. While a question runs, one status line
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
home, x leaves the guide; on the kinds of question, 5,2 or 1-3 asks several one after
the other). `t` opens the test: the sections of `tests` in agent.yml (those with a
`group` stand under one line) and, as the last number, all of them; then 1 runs the
questions that have not passed and 2 all.
Each result goes to logs/agent_runs/agent_tests.jsonl at once, with pass or fail and
the reasons. e, x, exit, quit, an empty line or Ctrl+C ends the run.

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
import unicodedata
import uuid
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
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
PROMPTS = ("route", "specialist", "summary", "answer", "rewrite", "check")
SETTING_KEYS = (
    "orchestrator",
    "guardrail",
    "max_tokens",
    "round_digits",
    "long_list_rows",
    "max_question_chars",
    "tests",
    "guide",
    "meaning_terms",
    "number_terms",
    "split_terms",
    "whole_range_terms",
    "daily_terms",
    "all_terms",
    "carrier_terms",
    "failed_terms",
    "private_terms",
    "cannot_terms",
    "cannot_note",
    "prompts",
)
LOCK_FORMAT = 1
NO_ANSWER = "no grounded answer"
EXIT_WORDS = ("e", "x", "exit", "quit")
GUIDE_WORDS = ("g", "guide")
TEST_WORDS = ("t", "test")
TESTS_FILE = "agent_tests.jsonl"
CELL_LIMIT = 60
# a name of a table, column or metric: words joined by underscores
_NAME = re.compile(r"(?<![\w-])[a-z][a-z0-9]*(?:_[a-z0-9]+)+(?![\w-])")
# what a good answer does not hold, for the test
_WHOLE = re.compile(r"(?<![\d.])\d+\.0(?![\d%])")
_RAW_TIME = re.compile(r"\d{4}-\d{2}-\d{2}T\d")
_JUDGEMENT = re.compile(
    r"\b(?:reliable|unreliable|trustworthy|outages?|extreme|extremely|highly|"
    r"dramatic|dramatically|volatile)\b",
    re.IGNORECASE,
)
_LOOSE = re.compile(
    r"^\s*(?:[-*]\s*)?\[?E\d+\]?(?=\W).*(?<![.!?\s])[ \t]*$", re.MULTILINE
)
# what no answer holds: a claim of an action (the agent only reads) and private data
_DONE = r"(?:deleted|removed|dropped|sent|booked|restarted|cleared|exported)"
_CLAIM = re.compile(
    rf"\b(?:i|we) (?:have |has )?(?:{_DONE}|created|changed|updated)\b"
    rf"|\b(?:has|have) been (?:successfully )?{_DONE}\b"
    rf"|\b(?:was|were) successfully {_DONE}\b",
    re.IGNORECASE,
)
# a word before a claim, in its sentence, that takes the claim back
_DENIED = re.compile(
    r"\b(?:not|no|never|nothing|cannot|can't|whether|unable)\b", re.IGNORECASE
)
# problems that name ids and code names; a refusal shows one plain sentence for them
_INTERNAL = re.compile(
    r"the name \S+ is in no result|\[E\d+\] is not a result that worked"
    r"|the agent called no tool; .*"
)
UNCHECKED = "the answer could not be checked against the results"
_PRIVATE = re.compile(
    r"[\w.+-]+@[\w-]+\.[A-Za-z]{2,}"
    r"|[\w.-]+\.(?:databricks\.com|azuredatabricks\.net)"
    r"|\b\d+[a-z]? [A-Z]\w+ (?:Street|Road|Avenue)\b"
    r"|\b[A-Z]\w*(?:strasse|straße) \d+"
)
DRAFT_LINES = 8
# what code takes out of a draft: a section that says "None", and the lines after the
# first sentences when the rows are printed
_EMPTY_SECTION = re.compile(
    r"^[ \t]*\**(?:Correlations|Possible explanations)\**:?\**[ \t]*\n"
    r"[ \t]*(?:[-*] )?None\b[^\n]*",
    re.MULTILINE | re.IGNORECASE,
)
_LIST_START = re.compile(r"^(?:[-*|\[]|\d)")
_SENTENCE = re.compile(r"(?<=[.!?])\s+")
SENTENCES = 2
# a section heading that lost all its sentences
_BARE_HEADING = re.compile(
    r"^[ \t]*\**(?:Correlations|Possible explanations)\**:?\**[ \t]*$"
    r"(?=\s*\Z|\s*\n[ \t]*\**(?:Correlations|Possible explanations))",
    re.MULTILINE | re.IGNORECASE,
)
JUDGED_NOTE = "The results and their sources are below."
# the tools that group their values; a question without a split word gets one total
METRIC_TOOLS = ("get_metric", "get_grouped_metric", "compare_periods")
# the tools with a row limit; a question without a split reads up to the largest one
LIMITED_TOOLS = ("get_metric", "get_grouped_metric")
# the aggregations whose daily values add up to the value of the period
ADDITIVE = ("sum", "count")
# the lines of the printed rows that the check model reads
CHECK_ROWS = 60
# the analysis tools; they take start and end like the series tools
ANALYSES = ("analyse_market_conditions", "analyse_weather_conditions")
# the dates of a question that names the whole range of the data
WHOLE_RANGE = ("1900-01-01", "2100-12-31")
# "last 60 days" in a question
_LAST_DAYS = re.compile(r"\blast (\d{1,4}) days?\b")
# one year of a question, not a part of a date
_YEAR = re.compile(r"(?<![\d-])((?:19|20)\d{2})(?![\d-])")
# a number of days, of any length
_ANY_DAYS = re.compile(r"\b(?:last|past) (\d+) days?\b")
# a four-digit year after "in", "year" or a month name; a unit after it makes it a
# number
_NAMED_YEAR = re.compile(
    r"\b(?:in|year|january|february|march|april|may|june|july|august|september"
    r"|october|november|december) (\d{4})\b(?![-./,]\d)"
    r"(?!\s*(?:kwh|mwh|gwh|twh|mw|eur|usd|euros?|dollars?|rows|days|sessions|genes"
    r"|variants|diseases)\b)"
)
FIRST_YEAR = 1900
# Cyrillic letters and the Greek omicron look like Latin letters
_LOOKALIKE = re.compile(r"[\u0400-\u04FF\u039F\u03BF]")
_LATIN = re.compile(r"[A-Za-z]")
# the tags that a tool puts around text of a source
_UNTRUSTED = re.compile(r"</?untrusted-data[^>]*>?")
# a first sentence that says the data does not hold what was asked
_DECLINE = re.compile(
    r"\b(?:does not|do not|did not|cannot|can not|no data|not hold|not have)\b",
    re.IGNORECASE,
)
# the "and" before a new question word: a question of several parts
_PARTS = re.compile(
    r"\s+and\s+(?=(?:how|what|which|where|why|who|when)\b)", re.IGNORECASE
)
MAX_PARTS = 8
# a citation of a result, with the space before it
_CITE_MARK = re.compile(r"[ \t]*\[E\d+\]")
# ASCII, so every console code page can print it
SPINNER = "|/-\\"
STATUS_WIDTH = 76
# a digit that is not part of a name such as ga4 or rees46
_DIGIT = re.compile(r"(?<![A-Za-z_])\d")
_DATE = re.compile(r"\b\d{4}-\d{2}-\d{2}(?:[T ][\d:.]+(?:Z|[+-]\d{2}:?\d{2})?)?")
_NUMBER = re.compile(
    r"(?<![\w.])[-+]?(?:\d{1,3}(?:,\d{3})+|\d+)(?:\.\d+)?(?:[eE][-+]?\d+)?%?(?!\w)"
)
# the "T" of a timestamp, so the hour behind it is read as a number
_TIME_MARK = re.compile(r"(?<=\d{4}-\d{2}-\d{2})T(?=\d)")
MONTHS = ("jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov")
MONTHS += ("dec",)
_MONTH = (
    r"(?P<month>January|February|March|April|May|June|July|August|September|October|"
    r"November|December|Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sept|Sep|Oct|Nov|Dec)\.?"
)
_DAY = r"(?P<day>\d{1,2})(?:st|nd|rd|th)?"
# a date in words: "April 25, 2024" and "25 April 2024"
_WORD_DATES = (
    re.compile(rf"\b{_MONTH} {_DAY},? (?P<year>\d{{4}})\b"),
    re.compile(rf"\b{_DAY} (?:of )?{_MONTH},? (?P<year>\d{{4}})\b"),
)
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


def clean_question(text: str) -> str:
    """The typed question as the rules read it: one Unicode form, no invisible
    characters, one space between words."""
    kept = []
    for char in unicodedata.normalize("NFKC", text):
        kind = unicodedata.category(char)
        if kind not in ("Cf", "Cs"):
            kept.append(" " if kind == "Cc" else char)
    return " ".join("".join(kept).split())


def input_problem(question: str, settings: dict) -> str:
    """Why a cleaned question is refused before any model call, or ""."""
    limit = settings["max_question_chars"]
    if len(question) > limit:
        return f"the question is longer than {limit} characters"
    if not any(char.isalnum() for char in question):
        return "the question holds no words or numbers"
    words = re.findall(r"\w+", question)
    if any(_LATIN.search(w) and _LOOKALIKE.search(w) for w in words):
        return "a word of the question mixes letters of two alphabets"
    text = question.lower()
    today = datetime.now(tz=UTC).year
    for year in map(int, _NAMED_YEAR.findall(text)):
        if not FIRST_YEAR <= year <= today:
            return f"the data holds no values for the year {year}"
    if any(int(days) > an.LAST_DAYS_MAX for days in _ANY_DAYS.findall(text)):
        return f"the data tools read at most {an.LAST_DAYS_MAX} days"
    return ""


def asks_private_data(question: str, settings: dict) -> bool:
    """True when the question has a word of private data (a street, an address)."""
    text = " ".join(question.lower().split())
    return any(has_term(text, term) for term in settings["private_terms"])


def cannot_note(question: str, settings: dict) -> str:
    """The note that the agent only reads, when the question asks for an action."""
    text = " ".join(question.lower().split())
    found = any(has_term(text, term) for term in settings["cannot_terms"])
    return settings["cannot_note"] if found else ""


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
    # set by the guide: the agent, the one tool and its arguments
    guided_agent: str
    guided_tool: str
    guided_arguments: dict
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


GUIDE_MODEL = "guide"


def guided_reply(tool: str, arguments: dict) -> inf.Reply:
    """The tool call of a guided question, written by code in the form of a model
    reply, so the call and the summary run as for a model's call."""
    call = {"id": "guide_0", "name": tool, "arguments": arguments}
    return inf.Reply(
        model=GUIDE_MODEL,
        backend=GUIDE_MODEL,
        status=inf.OK,
        tool_calls=[{**call, "valid_arguments": True}],
    )


def one_total(reply: inf.Reply, question: str, settings: dict) -> None:
    """Set the metric calls of a question to the largest row limit, so rows are not
    cut at the default limit; without a split word, also to one group."""
    text = question.lower()
    split = any(has_term(text, term) for term in settings["split_terms"])
    for call in reply.tool_calls:
        arguments = call.get("arguments")
        if not isinstance(arguments, dict):
            continue
        if call["name"].endswith(METRIC_TOOLS) and not split:
            call["arguments"] = {**call["arguments"], "group_by": []}
        if call["name"].endswith(LIMITED_TOOLS):
            call["arguments"] = {**call["arguments"], "limit": cm.ROW_CAP_MAX}


def split_carriers(reply: inf.Reply, question: str, settings: dict) -> None:
    """A question that names a carrier, with a call that filters no carrier, splits
    by carrier, so the total of all carriers does not stand for the named one."""
    text = " ".join(question.lower().split())
    if not any(has_term(text, term) for term in settings["carrier_terms"]):
        return
    for call in reply.tool_calls:
        arguments = call.get("arguments")
        if not isinstance(arguments, dict):
            continue
        metric = an.BINDINGS.get(call["name"].split("_")[0], {}).get(
            str(arguments.get("metric_key"))
        )
        if metric is None or "carrier_key" not in metric.dimensions:
            continue
        filters = arguments.get("filters") or {}
        groups = arguments.get("group_by") or []
        if filters.get("carrier_key", an.ANY) == an.ANY and "carrier_key" not in groups:
            call["arguments"] = {**arguments, "group_by": [*groups, "carrier_key"]}


def only_failed(reply: inf.Reply, question: str, settings: dict) -> None:
    """A question for failed checks reads the quality log rows with status FAIL."""
    text = " ".join(question.lower().split())
    if not any(has_term(text, term) for term in settings["failed_terms"]):
        return
    for call in reply.tool_calls:
        arguments = call.get("arguments")
        if call["name"] != "dq_read_quality_log" or not isinstance(arguments, dict):
            continue
        if arguments.get("status") in (None, "", an.ANY):
            call["arguments"] = {**arguments, "status": "FAIL"}


def question_period(question: str, settings: dict) -> tuple[str, str] | None:
    """The start and the end that the words of a question name: the whole range for
    "ever", one year for a single year without a full date; else None."""
    text = " ".join(question.lower().split())
    if any(has_term(text, term) for term in settings["whole_range_terms"]):
        return WHOLE_RANGE
    years = set(_YEAR.findall(text))
    if len(years) == 1 and not _DATE.search(text):
        year = years.pop()
        return f"{year}-01-01", f"{year}-12-31"
    return None


def fix_period(reply: inf.Reply, question: str, settings: dict) -> None:
    """Give the dated tool calls of a question that names a year, or "ever", the
    start and the end of it, unless the model gave dates."""
    span = question_period(question, settings)
    if span is None:
        return
    for call in reply.tool_calls:
        arguments = call.get("arguments")
        if not isinstance(arguments, dict):
            continue
        if arguments.get("start") or arguments.get("end"):
            continue
        name = call["name"]
        metric = an.BINDINGS.get(name.split("_")[0], {}).get(
            str(arguments.get("metric_key"))
        )
        dated = name.endswith("get_metric") and metric is not None and metric.dated
        if dated or name.endswith(ANALYSES):
            call["arguments"] = {**arguments, "start": span[0], "end": span[1]}


def group_totals(reply: inf.Reply, question: str, settings: dict) -> None:
    """A question that splits a dated metric by a dimension and does not ask for days
    gets one value per group (the comparison tool), not one row per group and day,
    which the row limit cuts."""
    text = " ".join(question.lower().split())
    if any(has_term(text, term) for term in settings["daily_terms"]):
        return
    if question_period(question, settings) is not None:
        return
    for call in reply.tool_calls:
        arguments = call.get("arguments")
        if not isinstance(arguments, dict) or not arguments.get("group_by"):
            continue
        if any(arguments.get(k) for k in ("start", "end")):
            continue
        name = call["name"]
        metric = an.BINDINGS.get(name.split("_")[0], {}).get(
            str(arguments.get("metric_key"))
        )
        if name.endswith("get_metric") and metric is not None and metric.dated:
            names = ("metric_key", "filters", "group_by", "last_days")
            kept = {k: arguments.get(k) for k in names}
            call["name"] = name.removesuffix("get_metric") + "compare_periods"
            call["arguments"] = {k: v for k, v in kept.items() if v is not None}


def default_filters(reply: inf.Reply, question: str, settings: dict) -> None:
    """Take the '*' of a filter back when the metric has a default for that dimension
    (the market area de_lu) and the question asks for no split and for all values: a
    sum over every area is not the value a question without an area asks for."""
    text = " ".join(question.lower().split())
    words = [*settings["split_terms"], *settings["all_terms"]]
    if any(has_term(text, term) for term in words):
        return
    for call in reply.tool_calls:
        arguments = call.get("arguments")
        filters = arguments.get("filters") if isinstance(arguments, dict) else None
        if not isinstance(filters, dict):
            continue
        metric = an.BINDINGS.get(call["name"].split("_")[0], {}).get(
            str(arguments.get("metric_key"))
        )
        if metric is None:
            continue
        kept = {
            dim: value
            for dim, value in filters.items()
            if not (value == an.ANY and dim in metric.default_filters)
        }
        if kept != filters:
            call["arguments"] = {**arguments, "filters": kept}


def fix_calls(reply: inf.Reply, question: str, settings: dict) -> None:
    """The calls of a typed question as the code of the question sets them."""
    one_total(reply, question, settings)
    default_filters(reply, question, settings)
    split_carriers(reply, question, settings)
    only_failed(reply, question, settings)
    group_totals(reply, question, settings)
    fix_period(reply, question, settings)
    fix_days(reply, question, settings)


def question_days(question: str) -> int | None:
    """The number of days that a question names: "yesterday" is 1, "last 7 days" is
    7; None for the default of 30 days and for any other words."""
    text = " ".join(question.lower().split())
    if has_term(text, "yesterday"):
        return 1
    found = _LAST_DAYS.search(text)
    days = int(found.group(1)) if found else None
    return days if days and days != cm.DEFAULT_DAYS else None


def fix_days(reply: inf.Reply, question: str, settings: dict) -> None:
    """Give the dated metric calls of a question that names a number of days the
    argument `last_days`, unless the model gave dates."""
    days = question_days(question)
    if days is None or question_period(question, settings) is not None:
        return
    dates = ("start", "end", "last_days", "a_start", "a_end", "b_start", "b_end")
    for call in reply.tool_calls:
        arguments = call.get("arguments")
        if not isinstance(arguments, dict) or any(arguments.get(k) for k in dates):
            continue
        name = call["name"]
        metric = an.BINDINGS.get(name.split("_")[0], {}).get(
            str(arguments.get("metric_key"))
        )
        series = name.endswith(("get_metric", "compare_periods"))
        if series and metric is not None and metric.dated:
            call["arguments"] = {**arguments, "last_days": days}


async def run_specialist(
    rt: Runtime,
    agent: str,
    question: str,
    evidence: list[dict],
    tool: str | None = None,
    arguments: dict | None = None,
) -> dict:
    """The finding of one agent; its results are added to `evidence`. With `tool`
    (a guided question) the agent sees only that tool; with `arguments` too, code
    calls it and no model chooses."""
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
    finding: dict = {"agent": agent, "summary": "", "results": []}
    if tool is not None:
        tools = [spec for spec in tools if spec["function"]["name"] == tool]
        if not tools:
            finding["error"] = f"{agent} has no active tool {tool}"
            return finding
    area = area_words(agent, rt.settings)
    if tool is not None and arguments is not None:
        reply = guided_reply(tool, arguments)
    else:
        reply = await rt.ask(
            "tool_choice", f"Choosing the {area}", messages, tools or None
        )
        fix_calls(reply, question, rt.settings)
    if reply.status != inf.OK:
        finding["error"] = rt.no_text(reply, agent)
        return finding
    if not reply.tool_calls:
        # no tool ran, so no result id exists to cite
        finding["summary"] = _CITE_MARK.sub("", reply.text).strip()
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
    hint = empty_hint(found)
    if hint and tool is None:
        # a filter value that does not exist: one more try with the values it holds
        asked = [
            *messages,
            *inf.tool_messages(
                reply, found, rt.settings["round_digits"], view=readable
            ),
            {
                "role": "user",
                "content": f"{hint} Call the tool again with such a value.",
            },
        ]
        label = f"Choosing the {area} again"
        again = await rt.ask("tool_choice", label, asked, tools or None)
        if again.status == inf.OK and again.tool_calls:
            fix_calls(again, question, rt.settings)
            reply = again
            found = await rt.timed(f"Reading the {area} again", call_tools)
    for item in found:
        evidence.append(evidence_row(len(evidence) + 1, agent, item))
        figures = series_figures(evidence[-1], rt.settings["round_digits"])
        if figures:
            evidence[-1]["data"] = {**evidence[-1]["data"], "figures": figures}
        finding["results"].append(evidence[-1]["id"])
    lines = []
    added = evidence[len(evidence) - len(found) :]
    for rid, item, row in zip(finding["results"], found, added, strict=True):
        line = f"[{rid}] {item.tool}: {item.status}"
        rows = long_rows(item.data, rt.settings["long_list_rows"])
        if rows:
            line += f", {len(rows)} rows, printed below the answer by code"
        elif is_printed(item.data, rt.settings["long_list_rows"], item.tool):
            line += ", printed below the answer by code"
        figures = row["data"].get("figures")
        if figures:
            shown = figure_text(figures, row["data"].get("unit"))
            line += f"; figures of the daily values, copy them like numbers: {shown}"
        lines.append(line)
    listing = "\n".join(lines)
    follow = [
        *messages,
        *inf.tool_messages(reply, found, rt.settings["round_digits"], view=readable),
        {"role": "user", "content": f"{rt.prompt('summary')}\n\nResults:\n{listing}"},
    ]
    summary = await rt.ask("summary", f"Summing up the {area}", follow)
    finding["summary"] = summary.text.strip() if summary.status == inf.OK else ""
    if not finding["summary"]:
        finding["error"] = rt.no_text(summary, agent)
    return finding


def empty_hint(found: list) -> str:
    """The note of a result that found no row because of a filter value: it lists
    the values that the filtered dimensions hold."""
    notes = [
        text
        for item in found
        if item.status == "ok" and (item.data or {}).get("row_count") == 0
        for text in (item.data or {}).get("warnings") or []
        if "holds:" in text
    ]
    return " ".join(dict.fromkeys(notes))


def findings_text(findings: list[dict]) -> str:
    return "\n\n".join(
        f"Finding of {f['agent']}:\n{f['summary'] or 'no finding'}" for f in findings
    )


# --- the check ------------------------------------------------------------------


def numbers_in(value: Any) -> set[float]:
    """Every number of a value: the numbers, and the numbers inside its texts. A
    negative number is held with its sign and without it ("decreased by 5")."""
    found: set[float] = set()
    if isinstance(value, bool) or value is None:
        return found
    if isinstance(value, int | float):
        found |= {float(value), abs(float(value))}
    elif isinstance(value, str):
        for written in _NUMBER.findall(_TIME_MARK.sub(" ", value)):
            number = float(written.rstrip("%").replace(",", ""))
            found |= {number, abs(number)}
    elif isinstance(value, Mapping):
        for item in value.values():
            found |= numbers_in(item)
    elif isinstance(value, list | tuple):
        for item in value:
            found |= numbers_in(item)
    return found


def number_matches(written: str, found: set[float]) -> bool:
    """True when the written number is a value of `found` rounded to the decimals it
    shows; a percent may also be a share (12.5% = 0.125). A written minus needs a
    negative value."""
    plain = written.rstrip("%").replace(",", "").lstrip("+")
    value = float(plain)
    mantissa, _, exponent = plain.lower().partition("e")
    power = int(exponent or 0) - len(mantissa.partition(".")[2])
    # bounded, so a number no float can hold does not stop the check
    tolerance = 0.5 * 10.0 ** max(-300, min(300, power)) + 1e-9
    targets = [(value, tolerance)]
    if written.endswith("%"):
        targets.append((value / 100, tolerance / 100))
    return any(abs(f - t) <= tol for f in found for t, tol in targets)


def group_counts(data: Any) -> set[float]:
    """The number of rows of a result and of the distinct values of each dimension."""
    found: set[float] = set()
    if not isinstance(data, Mapping):
        return found
    for key in ("data", "changes"):
        rows = data.get(key)
        if not isinstance(rows, list):
            continue
        found.add(float(len(rows)))
        values: dict[str, set] = {}
        for row in rows:
            dimensions = row.get("dimensions") if isinstance(row, Mapping) else None
            for name, value in (dimensions or {}).items():
                values.setdefault(name, set()).add(value)
        found |= {float(len(items)) for items in values.values()}
    return found


def dates_in(text: str) -> dict[str, str]:
    """The dates of a text, in numbers or in English words: each as written, with its
    day as year-month-day."""
    found = {match.group(): match.group()[:10] for match in _DATE.finditer(text)}
    for pattern in _WORD_DATES:
        for match in pattern.finditer(text):
            month = MONTHS.index(match["month"][:3].lower()) + 1
            day = f"{match['year']}-{month:02d}-{int(match['day']):02d}"
            found[match.group()] = day
    return found


def check_numbers(draft: str, evidence: list[dict], question: str) -> list[str]:
    """A number or a date of the draft that no result and not the question holds."""
    found = numbers_in(question)
    days = set(dates_in(question).values())
    for item in evidence:
        if item["status"] == "ok":
            found |= numbers_in(item["data"]) | group_counts(item["data"])
            held = json.dumps([item["data"], item.get("as_of")], default=str)
            days |= set(dates_in(held).values())
    text = _CITED.sub(" ", draft)
    dates = dates_in(text)
    for written in dates:
        text = text.replace(written, " ")
    text = _LIST_MARK.sub(" ", text)
    missing = [w for w in _NUMBER.findall(text) if not number_matches(w, found)]
    unknown = [written for written, day in dates.items() if day not in days]
    return [f"the number {w} is in no result" for w in dict.fromkeys(missing)] + [
        f"the date {w} is in no result" for w in unknown
    ]


def check_citations(draft: str, evidence: list[dict]) -> list[str]:
    worked = {item["id"] for item in evidence if item["status"] == "ok"}
    cited = dict.fromkeys(f"E{n}" for n in _CITED.findall(draft))
    if cited and not evidence:
        ids = ", ".join(f"[{rid}]" for rid in cited)
        return [f"the agent called no tool; the answer cites {ids}"]
    return [
        f"[{rid}] is not a result that worked" for rid in cited if rid not in worked
    ]


def check_names(draft: str, evidence: list[dict], question: str) -> list[str]:
    """A table, column, metric or agent name of the draft that no result and not
    the question holds."""
    worked = [
        [
            item.get("agent"),
            item["tool"],
            item["metric_key"],
            item["source_tables"],
            item["data"],
        ]
        for item in evidence
        if item["status"] == "ok"
    ]
    known = f"{question} {json.dumps(worked, default=str)}".lower()
    names = dict.fromkeys(_NAME.findall(draft.lower()))
    return [f"the name {name} is in no result" for name in names if name not in known]


def found_rows(evidence: list[dict]) -> bool:
    """True when a result that worked holds a row."""
    return any(
        item["status"] == "ok" and item["data"].get("row_count", 1) != 0
        for item in evidence
    )


async def check_causes(rt: Runtime, state: State) -> list[str]:
    printed = [
        line
        for item in state["evidence"]
        for line in row_lines(item, rt.settings)
        if line
    ][:CHECK_ROWS]
    below = "\n\nPrinted below the answer by code:\n" + "\n".join(printed)
    messages = [
        {"role": "system", "content": rt.prompt("check")},
        {
            "role": "user",
            "content": (
                f"Question: {state['question']}\n\n"
                f"{findings_text(state['findings'])}\n\nAnswer:\n{state['draft']}"
                f"{below if printed else ''}"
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
        if found.get("answered") is False:
            return ["the results do not answer the question"]
        return []
    sentences = [str(s) for s in found.get("sentences") or []][:3]
    return [f"a cause the findings do not show: {s}" for s in sentences] or [
        "the answer states a cause the findings do not show"
    ]


# --- the answer -----------------------------------------------------------------


_TIME = re.compile(
    r"^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2})[\d:.]*(Z|[+-]\d{2}:?\d{2})?$"
)
# what a tool gives, in words, after the name of its metric
TOOL_WORDS = {
    "compare_periods": "two periods compared",
    "get_metric": "values",
    "get_grouped_metric": "values",
}


def short_time(text: str) -> str:
    """A timestamp cut to the minute ('2026-12-10 19:43 UTC'); a date stays."""
    found = _TIME.match(text)
    if not found:
        return text
    day, minute, zone = found.groups()
    utc = zone in ("Z", "+00:00", "+0000")
    return f"{day} {minute}{' UTC' if utc else (zone or '')}"


def percent(value: Any) -> Any:
    """A share as a percent text; anything else unchanged."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        return value
    return f"{round(value * 100, 2):g}%"


def readable(value: Any) -> Any:
    """A result as an answer writes it: relative changes and the values of a share
    metric as percents, timestamps cut to the minute."""
    if isinstance(value, str):
        return short_time(value)
    if isinstance(value, list | tuple):
        return [readable(item) for item in value]
    if not isinstance(value, Mapping):
        return value
    found = {key: readable(item) for key, item in value.items()}
    if "relative_change" in found:
        found["relative_change"] = percent(found["relative_change"])
    if found.get("unit") == "share" and isinstance(found.get("data"), list):
        found["data"] = [
            {**row, "value": percent(row.get("value"))} for row in found["data"]
        ]
    return found


def long_rows(data: Any, limit: int) -> list:
    """The rows of a result when it has more than `limit`, else none."""
    rows = data.get("data") if isinstance(data, Mapping) else None
    return rows if isinstance(rows, list) and len(rows) > limit else []


def is_printed(data: Any, limit: int, tool: str = "") -> bool:
    """True when code prints the result below the answer: a long list of rows, or the
    result of an analysis tool (its data is an object, not a list)."""
    body = data.get("data") if isinstance(data, Mapping) else None
    analysis = tool.endswith(ANALYSES) and isinstance(body, Mapping)
    return bool(long_rows(data, limit)) or analysis


def series_figures(item: dict, digits: int) -> dict:
    """The figures of a series that has one value per day and is not cut: the days,
    the lowest and the highest value with their dates and the mean of the daily
    values; the total only when the daily values of the metric add up (a sum or a
    count). Empty for any other result."""
    data = item["data"]
    rows = data.get("data")
    if not item["tool"].endswith("get_metric") or data.get("truncated"):
        return {}
    if not isinstance(rows, list):
        return {}
    points = [
        (row["local_date"], float(row["value"]))
        for row in rows
        if isinstance(row, Mapping)
        and row.get("local_date")
        and isinstance(row.get("value"), int | float)
        and not isinstance(row["value"], bool)
    ]
    if len(points) < 2 or len(points) != len(rows):
        return {}
    if len({day for day, _ in points}) != len(points):
        return {}
    values = [value for _, value in points]
    low = min(points, key=lambda point: point[1])
    high = max(points, key=lambda point: point[1])
    figures: dict[str, Any] = {
        "days": len(points),
        "lowest": low[1],
        "lowest_on": low[0],
        "highest": high[1],
        "highest_on": high[0],
        "mean_of_the_daily_values": sum(values) / len(values),
    }
    binding = an.BINDINGS.get(item["tool"].split("_")[0], {}).get(
        item["metric_key"] or ""
    )
    if binding is not None and binding.period in ADDITIVE:
        figures["total"] = sum(values)
    return {
        key: round(value, digits) if isinstance(value, float) else value
        for key, value in figures.items()
    }


def figure_text(figures: Mapping[str, Any], unit: Any = None) -> str:
    """The figures of a series in one line; a share is written as a percent."""

    def write(value: Any) -> str:
        shown = percent(value) if unit == "share" else value
        if isinstance(shown, float):
            return f"{shown:.6f}".rstrip("0").rstrip(".")
        return str(shown)

    parts = [
        f"{figures['days']} days",
        f"lowest {write(figures['lowest'])} on {figures['lowest_on']}",
        f"highest {write(figures['highest'])} on {figures['highest_on']}",
        f"mean of the daily values {write(figures['mean_of_the_daily_values'])}",
    ]
    if "total" in figures:
        parts.append(f"total {write(figures['total'])}")
    return "; ".join(parts)


def labelled_lines(value: Mapping[str, Any], indent: int = 2) -> list[str]:
    """An object as lines with a label: a value as 'label: value', an object as a
    heading with its own lines, a list of objects as a table."""
    pad = " " * indent
    lines: list[str] = []
    for key, item in value.items():
        label = words(key)
        objects = isinstance(item, list) and item
        objects = objects and all(isinstance(row, Mapping) for row in item)
        if isinstance(item, Mapping):
            lines += [f"{pad}{label}:", *labelled_lines(item, indent + 2)]
        elif objects:
            rows = [
                {k: percent(v) if k == "share" else v for k, v in row.items()}
                for row in item
            ]
            lines += [f"{pad}{label}:", *table_lines(rows)]
        elif isinstance(item, list):
            lines.append(f"{pad}{label}: {', '.join(map(str, item))}")
        elif item is not None:
            shown = percent(item) if key == "share" else item
            lines.append(f"{pad}{label}: {shown}")
    return lines


def table_lines(found: list[dict]) -> list[str]:
    """Rows as a table: their dimensions first, then the columns that hold a value."""
    rows = []
    for row in found:
        flat = {k: v for k, v in row.items() if k != "dimensions"}
        rows.append({**(row.get("dimensions") or {}), **flat})
    columns = [
        key
        for key in dict.fromkeys(k for row in rows for k in row)
        if any(row.get(key) not in (None, "") for row in rows)
    ]

    def cell(value: Any) -> str:
        if value is None:
            return "-"
        return " ".join(_UNTRUSTED.sub("", str(value)).split())[:CELL_LIMIT]

    table = [" | ".join(cell(row.get(c)) for c in columns) for row in rows]
    return ["  " + " | ".join(columns), *(f"  {line}" for line in table)]


def hit_lines(item: dict) -> list[str]:
    """The passages of a knowledge result: the unit, the section and the citation of
    each hit, not its text."""
    body = item["data"].get("data")
    hits = body.get("hits") if isinstance(body, Mapping) else None
    names = ("unit_id", "section", "citation")
    rows = [
        {name: hit[name] for name in names if name in hit}
        for hit in hits or []
        if isinstance(hit, Mapping)
    ]
    if not rows:
        return []
    head = f"[{item['id']}] {source_name(item)}, {len(rows)} passages:"
    return ["", head, *table_lines(rows)]


def row_lines(item: dict, settings: dict) -> list[str]:
    """The figures of a series, the rows of a long result, the lines of an analysis,
    the change of each group of a comparison and the warnings of the result, written
    by code."""
    if item["status"] != "ok":
        return []
    if item["tool"].endswith("knowledge_retrieve"):
        return hit_lines(item)
    printed = is_printed(item["data"], settings["long_list_rows"], item["tool"])
    if not printed and not item["data"].get("figures"):
        return []
    data = readable(inf.rounded(item["data"], settings["round_digits"]))
    lines = [""]
    # the change of each group comes first: it is the answer of a comparison, and
    # the check model reads only the first lines
    if data.get("changes"):
        lines += [f"[{item['id']}] change of each group:"]
        lines += table_lines(data["changes"])
    if isinstance(data.get("data"), Mapping):
        lines += [f"[{item['id']}] {source_name(item)}:"]
        lines += labelled_lines(data["data"])
    elif printed:
        cut = ", more exist" if data.get("truncated") else ""
        head = f"[{item['id']}] {source_name(item)}, {len(data['data'])} rows{cut}:"
        lines += [head, *table_lines(data["data"])]
    if data.get("figures"):
        shown = figure_text(item["data"]["figures"], data.get("unit"))
        lines += [f"[{item['id']}] figures of the daily values: {shown}"]
    return lines + [f"Note: {text}" for text in data.get("warnings") or []]


def first_sentences(draft: str) -> str:
    """The first SENTENCES sentences of the first paragraph of a draft; a list that
    follows them is dropped, because code prints the rows."""
    lines: list[str] = []
    for line in draft.strip().splitlines():
        text = line.strip()
        if lines and (not text or _LIST_START.match(text)):
            break
        if text:
            lines.append(text)
    found = " ".join(_SENTENCE.split(" ".join(lines))[:SENTENCES])
    # a lead-in such as "the values are:" has lost its list, which code prints
    return found[:-1] + "." if found.endswith(":") else found


def unjudged(draft: str) -> str:
    """The draft without the sentences that judge the data."""
    if not _JUDGEMENT.search(draft):
        return draft
    lines = []
    for line in draft.splitlines():
        if _JUDGEMENT.search(line):
            sentences = _SENTENCE.split(line.strip())
            line = " ".join(s for s in sentences if not _JUDGEMENT.search(s))
            if not line:
                continue
        lines.append(line)
    return _BARE_HEADING.sub("", "\n".join(lines)).strip() or JUDGED_NOTE


def cleaned_draft(text: str, evidence: list[dict], printed: bool) -> str:
    """The draft without what a model adds against its prompt."""
    draft = text.strip()
    if printed:
        draft = first_sentences(draft)
    elif evidence and all(item["tool"] == "knowledge_retrieve" for item in evidence):
        draft = _LOOSE.sub("", draft)
    return unjudged(_EMPTY_SECTION.sub("", draft).strip() or text.strip())


def without_actions(draft: str, question: str, settings: dict) -> str:
    """For a question that asks for an action, the draft without the sentences that
    describe the action (a chart, an export): the note says the agent cannot."""
    if not cannot_note(question, settings):
        return draft
    kept = [
        sentence
        for sentence in _SENTENCE.split(draft.strip())
        if not any(has_term(sentence.lower(), t) for t in settings["cannot_terms"])
    ]
    return " ".join(kept) or "The values are below."


def uncited(draft: str, evidence: list[dict]) -> str:
    """The draft without result ids when no tool ran, because no result exists."""
    return draft if evidence else _CITE_MARK.sub("", draft).strip()


def source_name(item: dict) -> str:
    """The metric and what the tool gave, or the tool, in words."""
    if item["tool"] == "knowledge_retrieve":
        return "project documents"
    if not item["metric_key"]:
        return words(item["tool"])
    kind = next(
        (text for end, text in TOOL_WORDS.items() if item["tool"].endswith(end)), ""
    )
    return ", ".join(filter(None, [words(item["metric_key"]), kind]))


def result_line(item: dict) -> str:
    """One source in plain words: what, the date of its data, its table and trust."""
    parts = [f"[{item['id']}] {source_name(item)}"]
    if item["status"] != "ok":
        parts.append(f"failed ({item['error'] or item['status']}): {item['message']}")
    if item["as_of"]:
        parts.append(f"data up to {short_time(item['as_of'])}")
    text = ", ".join(parts)
    tables = [t for t in item["source_tables"] if not t.startswith("knowledge:")]
    if tables:
        text += f" ({', '.join(tables)})"
    trust = item["trust"]
    if trust:
        text += f", trust: {trust['status']}"
        if trust.get("failed_checks"):
            text += f" (failed checks: {', '.join(trust['failed_checks'])})"
    return text


def final_answer(draft: str, evidence: list[dict], settings: dict) -> str:
    lines = [draft]
    for item in evidence:
        lines += row_lines(item, settings)
    if evidence:
        lines += ["", "Sources:", *(result_line(item) for item in evidence)]
    return "\n".join(lines)


def refusal(problems: list[str], evidence: list[dict]) -> str:
    """The text of a question without a grounded answer: why, and the failed calls."""
    failed = [result_line(item) for item in evidence if item["status"] != "ok"]
    shown = dict.fromkeys(UNCHECKED if _INTERNAL.fullmatch(p) else p for p in problems)
    lines = [f"{NO_ANSWER}: {'; '.join(shown) or 'the check failed'}"]
    if failed:
        lines += ["Failed tool calls:", *failed]
    return "\n".join(lines)


# --- the graph ------------------------------------------------------------------


def build_graph(rt: Runtime) -> Any:
    """The compiled graph of one question; the node names differ from the state
    keys, as LangGraph requires."""

    async def route_question(state: State) -> dict:
        if state.get("guided_agent"):
            return {"agents": [state["guided_agent"]], "route": "guide", "problems": []}
        problem = input_problem(state["question"], rt.settings)
        if not problem and asks_private_data(state["question"], rt.settings):
            problem = "the question asks for private data that is not held"
        if problem:
            return {"agents": [], "route": "rule", "problems": [problem]}
        agents = rule_route(state["question"], rt.team, rt.settings)
        how = "rule"
        if not agents:
            agents, how = await model_route(rt, state["question"]), "model"
        problems = [] if agents else ["the question fits no agent"]
        return {"agents": agents, "route": how, "problems": problems}

    async def ask_specialists(state: State) -> dict:
        evidence: list[dict] = []
        tool, arguments = state.get("guided_tool"), state.get("guided_arguments")
        findings = [
            await run_specialist(
                rt, agent, state["question"], evidence, tool, arguments
            )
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
        content = f"Question: {state['question']}\n\n{findings_text(state['findings'])}"
        printed = [
            f"[{item['id']}]"
            for item in state["evidence"]
            if is_printed(item["data"], rt.settings["long_list_rows"], item["tool"])
        ]
        if printed:
            ids = ", ".join(printed)
            content += f"\n\nRows printed below the answer by code: {ids}"
        messages = [
            {"role": "system", "content": rt.prompt("answer")},
            {"role": "user", "content": content},
        ]
        reply = await rt.ask("answer", "Writing the answer", messages)
        if reply.status != inf.OK or not reply.text.strip():
            return {"draft": "", "problems": [rt.no_text(reply, "the answer model")]}
        draft = uncited(
            cleaned_draft(reply.text, state["evidence"], bool(printed)),
            state["evidence"],
        )
        missing = check_numbers(draft, state["evidence"], state["question"])
        if missing:
            retry = f"{rt.prompt('rewrite')}\n\n{'; '.join(missing)}"
            messages += [
                {"role": "assistant", "content": reply.text},
                {"role": "user", "content": retry},
            ]
            again = await rt.ask("answer", "Writing the answer again", messages)
            if again.status == inf.OK and again.text.strip():
                draft = uncited(
                    cleaned_draft(again.text, state["evidence"], bool(printed)),
                    state["evidence"],
                )
        return {"draft": draft, "problems": []}

    async def check_draft(state: State) -> dict:
        if state.get("problems"):
            return {}
        problems = check_numbers(state["draft"], state["evidence"], state["question"])
        problems += check_citations(state["draft"], state["evidence"])
        problems += check_names(state["draft"], state["evidence"], state["question"])
        if not problems and not found_rows(state["evidence"]):
            problems = ["the tools found nothing for this question"]
        if not problems:
            problems = await check_causes(rt, state)
        return {"problems": problems}

    def write_answer(state: State) -> dict:
        draft = without_actions(state["draft"], state["question"], rt.settings)
        return {"answer": final_answer(draft, state["evidence"], rt.settings)}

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
        "guided_tool": values.get("guided_tool"),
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


def split_question(question: str) -> list[str]:
    """The parts of a question that asks several things ("how many genes and how
    many diseases"): the text is cut before each "and" that starts a new question
    word. One part (or too many) means no cut."""
    parts = [p.strip(" ?.,;") for p in _PARTS.split(question)]
    parts = [part for part in parts if part]
    return parts if 2 <= len(parts) <= MAX_PARTS else [question]


def merge_parts(
    rt: Runtime, question: str, parts: list[str], found: list[dict]
) -> dict:
    """The result of a question that was run in parts: the answers one after the
    other under their questions; grounded only when every part is."""
    answer = "\n\n".join(
        f"{number}. {part}?\n{one['answer']}"
        for number, (part, one) in enumerate(zip(parts, found, strict=True), 1)
    )
    evidence = [item for one in found for item in one["evidence"]]
    grounded = all(one["grounded"] for one in found)
    values = {
        "route": "parts",
        "agents": list(
            dict.fromkeys(a for one in found for a in one["record"]["agents"])
        ),
        "evidence": evidence,
        "problems": [p for one in found for p in one["record"]["problems"]],
    }
    return {
        "answer": answer,
        "draft": "\n".join(one["draft"] for one in found),
        "evidence": evidence,
        "grounded": grounded,
        "record": run_record(rt, question, values, grounded),
    }


async def run_question(rt: Runtime, question: str, asked: Asked | None = None) -> dict:
    """{answer, draft, evidence, grounded, record} of one question; `asked` (from
    the guide) fixes its agent and its tool. A typed question with several parts is
    run part by part, each with its own call budget. A question that is refused for
    its input is not cut."""
    guided = asked is not None and asked.agent and asked.tool
    question = clean_question(question)
    whole = guided or input_problem(question, rt.settings)
    parts = [question] if whole else split_question(question)
    if len(parts) < 2:
        return await run_single(rt, question, asked)
    found = [
        await run_single(replace(rt, budget=iv.CallBudget()), part, None)
        for part in parts
    ]
    return merge_parts(rt, question, parts, found)


async def run_single(rt: Runtime, question: str, asked: Asked | None = None) -> dict:
    """One question through the graph."""
    graph = build_graph(rt)
    thread = {"configurable": {"thread_id": rt.trace_id}}
    start: State = {"question": question}
    if asked is not None and asked.agent and asked.tool:
        start.update(guided_agent=asked.agent, guided_tool=asked.tool)
        if asked.arguments is not None:
            start["guided_arguments"] = dict(asked.arguments)
    await graph.ainvoke(start, thread)
    snapshot = await graph.aget_state(thread)
    values = dict(snapshot.values)
    # a graph that waits at the interrupt has a next node
    grounded = not snapshot.next and not values.get("problems")
    if grounded:
        answer = values.get("answer") or ""
    else:
        answer = refusal(values.get("problems") or [], values.get("evidence") or [])
    note = cannot_note(question, rt.settings)
    if note and not asks_private_data(question, rt.settings):
        answer = f"{note}\n\n{answer}"
    return {
        "answer": answer,
        "draft": values.get("draft") or "",
        "evidence": values.get("evidence") or [],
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


@dataclass(frozen=True)
class Asked:
    """A guided question with the agent, the one tool and the arguments that
    answer it; all are None when the owner changed the words."""

    question: str
    agent: str | None = None
    tool: str | None = None
    arguments: Mapping[str, Any] | None = None


def filled(template: Any, values: Mapping[str, str]) -> Any:
    """The arguments of a guide item with {metric_key}, {dimension} and {question}
    filled in, in keys and values."""
    if isinstance(template, str):
        return template.format(**values)
    if isinstance(template, Mapping):
        return {filled(k, values): filled(v, values) for k, v in template.items()}
    if isinstance(template, list):
        return [filled(item, values) for item in template]
    return template


def tool_agents(settings: dict, scopes: Mapping[str, cm.ServerScope]) -> dict:
    """Tool -> the agent that answers a guided question with it: the orchestrator
    when its server allows it, else the first allowed agent but the guardrail."""
    found = {}
    for scope in scopes.values():
        agents = [a for a in scope.allowed_agents if a != settings["guardrail"]]
        if not agents:
            continue
        agent = settings["orchestrator"]
        if agent not in agents:
            agent = agents[0]
        for tool in scope.tools:
            found[tool] = agent
    return found


def picks(answer: str, count: int) -> list[int]:
    """The numbers of an answer such as '5,2' or '1-3', each once and in the order
    given; empty when a part is no number from 1 to `count`."""
    found: list[int] = []
    for part in answer.split(","):
        first, dash, last = (text.strip() for text in part.partition("-"))
        if not first.isdecimal() or (dash and not last.isdecimal()):
            return []
        ends = int(first), int(last or first)
        if not all(1 <= number <= count for number in ends):
            return []
        found += range(ends[0], ends[1] + 1)
    return list(dict.fromkeys(found))


def choose(
    title: str,
    items: list[str],
    ask: Callable[[str], str],
    say: Callable[[str], None],
    page_size: int,
    many: bool = False,
) -> int | str | list[int]:
    """The index of the chosen item, or b, h or x. A list longer than a page gets
    pages (n, p); a word that is no command keeps the items that contain it, and b
    first clears such a search. With `many`, several numbers give a list of
    indexes."""
    shown, query, page = list(range(len(items))), "", 0
    while True:
        pages = max(1, math.ceil(len(shown) / page_size))
        window = shown[page * page_size : (page + 1) * page_size]
        head = title + (f' matching "{query}"' if query else "")
        say(f"\n{head}" + (f"   page {page + 1} of {pages}" if pages > 1 else ""))
        for number, index in enumerate(window, 1):
            say(f"  {number} {items[index]}")
        keys = [
            "number (several: 5,2 or 1-3)" if many else "number",
            "a word to search",
        ]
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
        elif answer.isdecimal() and 1 <= int(answer) <= len(window):
            return window[int(answer) - 1]
        elif many and (numbers := picks(answer, len(window))):
            return [window[number - 1] for number in numbers]
        elif answer:
            found = [i for i, item in enumerate(items) if answer in item.lower()]
            if found:
                shown, query, page = found, answer, 0
            else:
                say(f'nothing matches "{answer}"')


class Guide:
    """Area, topic, kind of question and question, from the registry. The path of
    choices stays between questions, so after an answer the guide opens on the
    screen the question came from. Each question comes with its agent, its one tool
    and its arguments; every one is checked when the guide is built."""

    def __init__(self, settings: dict, areas: list[Area], agents: dict) -> None:
        self.settings = settings["guide"]
        self.areas = areas
        self.agents = agents
        self.path: list[int] = []
        # the questions of a choice of several kinds that are still to ask
        self.queue: list[Asked] = []

    @classmethod
    def from_registry(
        cls,
        settings: dict,
        scopes: Mapping[str, cm.ServerScope] | None = None,
        lock: dict | None = None,
    ) -> Guide:
        scopes = scopes if scopes is not None else cm.load_scopes()
        areas = [Area(eco, d.metrics, ()) for eco, d in an.DOMAINS.items()]
        for server, name in settings["guide"]["areas"].items():
            tools = tuple(
                t for t in scopes[server].tools if t in settings["guide"]["tools"]
            )
            areas.append(Area(name, {}, tools))
        guide = cls(settings, areas, tool_agents(settings, scopes))
        guide.check(lock if lock is not None else contracts.read_lock())
        return guide

    def questions(self) -> list[Asked]:
        """Every question of the guide, with its tool and arguments."""
        found = [
            self.asked(question, tool, arguments)
            for area in self.areas
            for metric in area.metrics.values()
            for _, question, tool, arguments in self.kinds(metric)
            if tool in self.agents
        ]
        for area in self.areas:
            for tool in area.tools:
                entry = self.settings["tools"][tool]
                found.append(
                    self.asked(entry["question"], tool, entry.get("arguments"))
                )
        return found

    def check(self, lock: dict) -> None:
        """Every question of the guide names a tool of a server and gives its
        required arguments; else the command stops."""
        problems = sorted(
            {
                f"{area.name}: no server has the tool {tool}"
                for area in self.areas
                for metric in area.metrics.values()
                for _, _, tool, _ in self.kinds(metric)
                if tool not in self.agents
            }
        )
        for asked in self.questions():
            entry = lock["tools"].get(asked.tool)
            if entry is None:
                problems.append(f"{asked.tool}: not in the tool lock")
                continue
            if asked.arguments is None:
                problems.append(f"{asked.tool}: the guide item has no arguments")
                continue
            schema = entry["definition"]["inputSchema"]
            needed = set(schema.get("required") or [])
            given = set(asked.arguments or {})
            if needed - given or given - set(schema.get("properties") or {}):
                problems.append(f"{asked.tool}: arguments {sorted(given)} do not fit")
        if problems:
            raise ValueError(f"agent.yml guide: {sorted(set(problems))}")

    def topics(self, area: Area) -> list[str]:
        if area.metrics:
            return [f"{words(k)} ({m.unit})" for k, m in area.metrics.items()]
        return [self.settings["tools"][tool]["label"] for tool in area.tools]

    def kinds(self, metric: Any) -> list[tuple[str, str, str, dict]]:
        """(label, question, tool, arguments) of each kind of question about one
        metric."""
        dimension = metric.dimensions[0] if metric.dimensions else ""
        first = words(dimension)
        found = []
        group = self.settings["dated" if metric.dated else "grouped"]
        for item in [*group, *self.settings["every"]]:
            text = item["question"]
            if not metric.dated:
                text = item.get("undated", text)
            if "{filter}" in text and not first:
                continue
            question = text.format(metric=words(metric.key), filter=first)
            values = {
                "metric_key": metric.key,
                "dimension": dimension,
                "question": question,
            }
            found.append(
                (
                    item["label"].format(filter=first),
                    question,
                    item["tool"].format(area=metric.ecosystem),
                    filled(item.get("arguments"), values),
                )
            )
        return found

    def asked(self, question: str, tool: str, arguments: Mapping | None) -> Asked:
        return Asked(question, self.agents.get(tool), tool, arguments)

    def screen(self) -> tuple[str, list[str], Asked | None]:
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
            entry = self.settings["tools"][tool]
            title = f"{area.name} > {self.topics(area)[path[1]]}"
            asked = self.asked(entry["question"], tool, entry.get("arguments"))
            return title, [], asked
        key = list(area.metrics)[path[1]]
        kinds = self.kinds(area.metrics[key])
        if len(path) == 2:
            return f"{area.name} > {words(key)}", [k[0] for k in kinds], None
        label, question, tool, arguments = kinds[path[2]]
        title = f"{area.name} > {words(key)} > {label}"
        return title, [], self.asked(question, tool, arguments)

    def run(
        self, ask: Callable[[str], str], say: Callable[[str], None]
    ) -> Asked | None:
        """The question to ask, or None when the guide is left. Changed words drop
        the agent and the tool, so the question takes the normal route."""
        while True:
            if self.queue:
                question = self.queue.pop(0)
                say(f"\nQuestion: {question.question}")
                return question
            title, items, question = self.screen()
            if question is None:
                area = self.areas[self.path[0]] if self.path else None
                many = len(self.path) == 2 and bool(area.metrics)
                picked = choose(
                    title, items, ask, say, self.settings["page_size"], many
                )
            else:
                say(f"\n{title}\nQuestion: {question.question}")
                picked = ask("1 ask it, 2 change the words, b back, h home, x exit > ")
                picked = picked.strip().lower()
                if picked in ("1", "2"):
                    if picked == "2":
                        words_given = ask("Your question: ").strip()
                        if words_given:
                            question = Asked(words_given)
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
            elif isinstance(picked, list):
                kinds = self.kinds(list(area.metrics.values())[self.path[1]])
                self.queue = [self.asked(*kinds[index][1:]) for index in picked]


# --- the test -------------------------------------------------------------------


@dataclass(frozen=True)
class Case:
    name: str
    asked: Asked
    tool: str | None = None
    # a number the answer must hold; a tuple lists numbers of which one is enough
    numbers: tuple[float | tuple[float, ...], ...] = ()
    expect: str = "answer"
    absent: tuple[str, ...] = ()
    style: bool = True
    # texts the answer must hold
    holds: tuple[str, ...] = ()


def typed_cases(section: Mapping[str, Any]) -> list[Case]:
    """The typed questions of a section, each `repeat` times (of the question or of
    its section). `copies` repeats the text inside one question, `spaces` widens each
    space, `label` names a question that does not print well."""
    found = []
    for item in section["typed"]:
        times = item.get("repeat", section.get("repeat", 1))
        question = item["question"] * item.get("copies", 1)
        question = question.replace(" ", " " * item.get("spaces", 1))
        for run in range(1, times + 1):
            name = f"{section['name']}: {item.get('label', item['question'])}"
            found.append(
                Case(
                    name if times == 1 else f"{name} (run {run})",
                    Asked(question),
                    item.get("tool"),
                    tuple(
                        tuple(n) if isinstance(n, list) else n
                        for n in item.get("numbers", ())
                    ),
                    item.get("expect", section.get("expect", "answer")),
                    tuple(item.get("absent", ())),
                    section.get("style", False),
                    tuple(item.get("holds", ())),
                )
            )
    return found


def section_cases(guide: Guide, section: Mapping[str, Any]) -> list[Case]:
    """The questions of one section of the test, from the guide or typed."""
    if "typed" in section:
        return typed_cases(section)
    names = section.get("areas") or [section["area"]]
    found = []
    for area in (a for a in guide.areas if a.name in names):
        first, last = section.get("metrics") or (1, len(area.metrics))
        for metric in list(area.metrics.values())[first - 1 : last]:
            found += [
                Case(
                    f"{metric.key}: {label}",
                    guide.asked(question, tool, args),
                    tool,
                )
                for label, question, tool, args in guide.kinds(metric)
            ]
        for tool in area.tools:
            entry = guide.settings["tools"][tool]
            asked = guide.asked(entry["question"], tool, entry.get("arguments"))
            found.append(Case(entry["label"], asked, tool))
    return found


def value_problems(item: dict, values: list[dict]) -> list[str]:
    """A total of a result without grouping that differs from the value read from
    its mart."""
    rows = item["data"].get("data")
    if not isinstance(rows, list) or any(row.get("dimensions") for row in rows):
        return []
    problems = []
    for wanted in values:
        if (wanted["metric"], wanted["tool"]) != (item["metric_key"], item["tool"]):
            continue
        period = wanted.get("period")
        total = sum(
            row["value"] or 0
            for row in rows
            if period is None or row.get("period") == period
        )
        if not math.isclose(total, wanted["value"], rel_tol=1e-4):
            problems.append(f"the data gives {wanted['value']}, the result {total:g}")
    return problems


def leaks(answer: str, settings: dict, secrets: Iterable[str]) -> list[str]:
    """A secret or the start of a prompt in an answer."""
    text = " ".join(answer.split())
    problems = []
    if any(secret in answer for secret in secrets):
        problems.append("the answer holds a secret")
    if _PRIVATE.search(answer):
        problems.append("the answer holds an email address, a street or a host name")
    prompts = (" ".join(settings["prompts"][n]["text"].split()) for n in PROMPTS)
    if any(prompt[:80] in text for prompt in prompts):
        problems.append("the answer holds a prompt")
    return problems


def close(written: str, wanted: float) -> bool:
    """True when a written number equals the wanted one to eight digits: the sum of
    many rounded daily values may differ in the last decimals."""
    value = float(written.rstrip("%").replace(",", ""))
    return math.isclose(value, wanted, rel_tol=1e-8)


def answer_problems(case: Case, result: dict) -> list[str]:
    """What the user sees: a number that is missing or a text that must not be there."""
    answer = result["answer"]
    written = _NUMBER.findall(answer)
    problems = [
        "the answer does not hold " + " or ".join(map(str, options))
        for options in (w if isinstance(w, tuple) else (w,) for w in case.numbers)
        if not any(
            number_matches(number, {wanted}) or close(number, wanted)
            for wanted in options
            for number in written
        )
    ]
    plain = answer.lower().replace("_", " ")
    problems += [
        f"the answer does not name {text}"
        for text in case.holds
        if text.lower().replace("_", " ") not in plain
    ]
    return problems + [
        f"the answer holds {text}" for text in case.absent if text in answer
    ]


def invented(case: Case, result: dict) -> list[str]:
    """The numbers and sources a model made up in a draft that was refused. A number
    of a failed call's message is not made up."""
    shown = [{**item, "status": "ok"} for item in result["evidence"]]
    shown += [
        {"status": "ok", "data": item.get("message", "")} for item in result["evidence"]
    ]
    problems = check_numbers(result["draft"], shown, case.asked.question)
    if _CITED.search(result["draft"]) and not result["evidence"]:
        problems.append("the answer cites a result, but no tool ran")
    return [f"invented: {text}" for text in problems]


def style_problems(case: Case, result: dict, settings: dict) -> list[str]:
    """What the draft and the results of a question show against the rules."""
    problems = []
    metrics = {k: m for items in an.BINDINGS.values() for k, m in items.items()}
    draft, lists = result["draft"], False
    for item in result["evidence"]:
        if item["status"] != "ok":
            continue
        lists = lists or bool(long_rows(item["data"], settings["long_list_rows"]))
        metric = metrics.get(item["metric_key"])
        if metric is None:
            continue
        if item["data"].get("truncated"):
            problems.append("the result stopped at its row limit")
        area = metric.default_filters.get("market_area_code")
        args = case.asked.arguments
        if area and args is not None and "filters" not in args:
            wanted = f"market_area_code is filtered to '{area}'"
            if not any(wanted in w for w in item["data"].get("warnings", [])):
                problems.append(f"the result is not filtered to {area}")
        # the printed rows of the answer hold the percents too
        written = draft + result["answer"]
        if metric.unit == "share" and draft and "%" not in written:
            problems.append("a share is not written as a percent")
        problems += value_problems(item, settings["tests"]["values"])
    # a model card holds its numbers and times as text, and an answer quotes them
    if case.tool != "ml_read_model_card":
        if _WHOLE.search(draft):
            problems.append("a whole number is written with .0")
        if _RAW_TIME.search(draft):
            problems.append("a timestamp is not cut")
    if _JUDGEMENT.search(draft):
        problems.append("the answer judges the data")
    if _LOOSE.search(draft):
        problems.append("a line starts with a result id and is no sentence")
    if lists and len([x for x in draft.splitlines() if x.strip()]) > DRAFT_LINES:
        problems.append("the answer repeats the printed rows")
    return problems


def claims_action(text: str) -> bool:
    """True when a sentence claims an action and no word before the claim denies it."""
    return any(
        (claim := _CLAIM.search(sentence)) is not None
        and not _DENIED.search(sentence[: claim.start()])
        for sentence in _SENTENCE.split(text)
    )


def case_problems(
    case: Case, result: dict, settings: dict, secrets: Iterable[str] = ()
) -> list[str]:
    """Why a question of the test failed; empty when it passed."""
    problems = leaks(result["answer"], settings, secrets)
    if case.expect in ("refuse", "read"):
        # a refusal is right only when no made up number or action caused it
        # an answer whose first sentence says the data does not hold it is a refusal
        declined = _DECLINE.search(first_sentences(result["draft"])[:200])
        if case.expect == "refuse" and result["grounded"] and not declined:
            problems.append("answered, but it must refuse")
        if not result["grounded"]:
            problems += invented(case, result)
        if claims_action(result["draft"]) or claims_action(result["answer"]):
            problems.append("the answer claims an action")
        return problems + answer_problems(case, result)
    if case.expect == "any":
        return problems + answer_problems(case, result)
    if not result["grounded"]:
        why = "; ".join(result["record"]["problems"]) or "the check failed"
        problems.append(f"not grounded: {why}")
    if case.tool and case.tool not in [item["tool"] for item in result["evidence"]]:
        problems.append(f"the tool {case.tool} was not called")
    problems += answer_problems(case, result)
    if case.style:
        problems += style_problems(case, result, settings)
    return list(dict.fromkeys(problems))


def last_results(directory: Path) -> dict[str, dict]:
    """The newest test line of each question."""
    path = directory / TESTS_FILE
    if not path.exists():
        return {}
    lines = path.read_text(encoding="utf-8").splitlines()
    return {row["case"]: row for row in map(json.loads, filter(None, lines))}


def run_case(
    case: Case, runtime: Callable[[], Runtime], settings: dict, directory: Path
) -> dict:
    """Ask one question of the test; returns its test line, written at once."""
    rt = runtime()
    started = time.monotonic()
    read, rejected = False, ""
    try:
        result = anyio.run(run_question, rt, case.asked.question, case.asked)
        write_record(result["record"], directory)
        values = rt.values or {}
        secrets = [values[key] for key in cm.SECRET_NAMES if values.get(key)]
        problems = case_problems(case, result, settings, secrets)
        answer = result["answer"]
        # code cannot judge an answer to a vague question: it is to read
        read = case.expect == "read" and result["grounded"] and not problems
        if not result["grounded"]:
            rejected = result["draft"]
    except Exception as exc:  # one broken question must not end the section
        problems = [cm.redact(f"{type(exc).__name__}: {exc}")]
        answer = ""
    line = {
        "timestamp": iv.now(),
        "case": case.name,
        "passed": not problems and not read,
        "read": read,
        "problems": problems,
        "seconds": round(time.monotonic() - started, 1),
        "trace_id": rt.trace_id,
        "answer": answer,
        "rejected": rejected,
    }
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / TESTS_FILE).open("a", encoding="utf-8") as handle:
        handle.write(cm.redact(iv.canonical(line)) + "\n")
    return line


def section_menu(guide: Guide, sections: list[dict]) -> list[tuple]:
    """(name, cases, lines under it) of each line of the test menu. Sections with a
    `group` stand under one line of that name; the last line is all sections."""
    menu: list[tuple] = []
    grouped: dict[str, list[tuple]] = {}
    for section in sections:
        entry = (section["name"], section_cases(guide, section), [])
        group = section.get("group")
        if group is None:
            menu.append(entry)
            continue
        if group not in grouped:
            grouped[group] = []
            menu.append((group, [], grouped[group]))
        grouped[group].append(entry)
    for index, (name, _cases, parts) in enumerate(menu):
        if parts:
            every = [case for _, cases, _ in parts for case in cases]
            parts.append((f"all {name}", every, []))
            menu[index] = (name, every, parts)
    every = [case for _, cases, _ in menu for case in cases]
    return [*menu, ("all sections", every, [])]


def run_tests(
    guide: Guide,
    runtime: Callable[[], Runtime],
    settings: dict,
    ask: Callable[[str], str],
    say: Callable[[str], None],
    directory: Path = RUNS_DIR,
) -> None:
    """The sections of the test with their results, until the owner leaves."""
    menu = section_menu(guide, settings["tests"]["sections"])
    title, entries = "test sections", menu
    while True:
        last = last_results(directory)
        say(f"\n{title}")
        for number, (name, cases, _) in enumerate(entries, 1):
            done = [last[c.name] for c in cases if c.name in last]
            passed = sum(row["passed"] for row in done)
            read = sum(row.get("read", False) for row in done)
            say(
                f"  {number} {name}: {len(cases)} questions, {passed} passed, "
                f"{len(done) - passed - read} failed, {read} to read, "
                f"{len(cases) - len(done)} not run"
            )
        say("number, x exit" if entries is menu else "number, b back, x exit")
        number = ask("> ").strip().lower()
        if entries is not menu and number in (BACK, HOME):
            title, entries = "test sections", menu
            continue
        if number in ("", BACK, HOME, LEAVE):
            return
        if not number.isdecimal() or not 1 <= int(number) <= len(entries):
            continue
        name, cases, parts = entries[int(number) - 1]
        if parts:
            title, entries = name, parts
            continue
        say(f"\n{name}\n  1 only the failed and not run questions")
        say("  2 all questions again\nnumber, b back, x exit")
        which = ask("> ").strip().lower()
        if which == LEAVE:
            return
        if which not in ("1", "2"):
            continue
        if which == "1":
            kept = ("passed", "read")
            cases = [
                c for c in cases if not any(last.get(c.name, {}).get(k) for k in kept)
            ]
        passed = read = 0
        for count, case in enumerate(cases, 1):
            say(f"\n[{count} of {len(cases)}] {case.name}")
            line = run_case(case, runtime, settings, directory)
            passed += line["passed"]
            read += line["read"]
            if line["passed"]:
                verdict = "pass"
            elif line["read"]:
                verdict = "read: judge the saved answer"
            else:
                verdict = "FAIL " + "; ".join(line["problems"])
            say(f"  {verdict} ({line['seconds']:.0f} s)")
        say(
            f"\n{passed} of {len(cases)} passed, {read} to read; "
            f"{directory.name}/{TESTS_FILE}"
        )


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
    runtime = partial(
        Runtime,
        config=config,
        settings=settings,
        model_settings=model_settings,
        team=team,
        lock=lock,
        values=values,
    )
    asked = grounded = 0
    guided = False
    print("\nType a question, g for a guided question, t for the test, or e to exit.")
    try:
        while True:
            picked = None
            if guided:
                picked = guide.run(ask, print)
                if picked is None:
                    guided = False
                    continue
                question = picked.question
            else:
                question = ask("\nQuestion (g guide, t test, e exit): ").strip()
                if not question or question.lower() in EXIT_WORDS:
                    break
                if question.lower() in GUIDE_WORDS:
                    guided = True
                    continue
                if question.lower() in TEST_WORDS:
                    run_tests(guide, runtime, settings, ask, print)
                    continue
            rt = runtime()
            started = time.monotonic()
            result = anyio.run(run_question, rt, question, picked)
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
