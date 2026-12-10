"""Unit tests for the question graph: agents, route, check, prompts and whole runs.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: December 2026

No test calls a model or starts a tool server: the model replies are fixed responses
and the tool session returns fixed results through the real `invoke_tool`.
"""

from __future__ import annotations

import copy
import json
from types import SimpleNamespace

import anyio
import pytest

from ai import agent as ag
from ai import inference as inf
from ai.mcp_servers import contracts
from ai.tools import analytics as an
from ai.tools import common as cm

pytestmark = [pytest.mark.unit, pytest.mark.ai]

SETTINGS = ag.load_settings()
TEAM = ag.load_team(SETTINGS)
CONFIG = inf.load_config()
PRICE = {
    "metric_key": "average_market_price",
    "unit": "EUR/MWh",
    "data": [
        {
            "local_date": "2026-11-01",
            "dimensions": {"market_area_code": "de_lu"},
            "value": 81.234,
        }
    ],
    "source_tables": ["energy_analytics.market_price_daily"],
    "as_of": "2026-11-30",
    "row_count": 1,
    "truncated": False,
    "warnings": [],
    "trust": {"status": "warn", "failed_checks": ["freshness"], "checked_at": None},
}
QUESTION = "how did the average market price change last month?"


class Response:
    def __init__(self, body: object) -> None:
        self.status_code = 200
        self._body = body
        self.text = ""

    def json(self) -> object:
        return self._body


def said(text: str = "", *tools: tuple[str, dict], finish: str = "stop") -> Response:
    calls = [
        {"id": f"c{n}", "function": {"name": name, "arguments": json.dumps(args)}}
        for n, (name, args) in enumerate(tools)
    ]
    message = {"content": text, "tool_calls": calls}
    usage = {"prompt_tokens": 10, "completion_tokens": 5}
    choice = {"message": message, "finish_reason": finish}
    return Response({"choices": [choice], "usage": usage})


def poster(*responses: Response):
    left = list(responses)
    sent = []

    def post(url, **kwargs):
        sent.append(kwargs["json"])
        return left.pop(0)

    post.sent = sent
    return post


class Session:
    """A tool session that returns the given structured result for each tool."""

    def __init__(self, results: dict) -> None:
        self.results = results
        self.calls: list[tuple[str, dict]] = []

    async def call_tool(self, name, arguments, read_timeout_seconds=None):
        self.calls.append((name, arguments))
        return SimpleNamespace(
            isError=False, structuredContent=self.results[name], content=[]
        )


def runtime(tmp_path, post, session: Session) -> ag.Runtime:
    async def opener(ctx, server, stack):
        return session

    return ag.Runtime(
        config=ag.agent_config(CONFIG, SETTINGS),
        settings=SETTINGS,
        model_settings=inf.Settings(host="https://example.invalid", headers=dict),
        team=TEAM,
        lock=contracts.read_lock(),
        post=post,
        opener=opener,
        log_dir=tmp_path / "tool_calls",
        say=lambda text: None,
    )


# --- the agents and the route ---------------------------------------------------


def test_the_team_comes_from_the_registry():
    scopes = cm.load_scopes()
    for domain in an.DOMAINS.values():
        agent = domain.scope.allowed_agents[0]
        assert domain.scope.server in TEAM[agent].servers
        assert "knowledge_tools" in TEAM[agent].servers
    assert SETTINGS["guardrail"] not in TEAM
    orchestrator = TEAM[SETTINGS["orchestrator"]]
    assert all(not scopes[s].schemas for s in orchestrator.servers)


def test_the_specialist_sees_each_metric_with_its_filters():
    about = TEAM["genomics_specialist"].about
    gene_count = an.BINDINGS["genomics"]["gene_count"]
    assert f"gene_count (filters: {', '.join(gene_count.dimensions)})" in about


def test_the_model_calls_of_the_graph_have_their_own_token_limit():
    config = ag.agent_config(CONFIG, SETTINGS)
    assert config["limits"]["max_tokens"] == SETTINGS["max_tokens"]
    assert CONFIG["limits"]["max_tokens"] != SETTINGS["max_tokens"]


def test_a_meaning_question_goes_to_the_knowledge_tool():
    question = "what is the grain of the average market price metric?"
    assert ag.rule_route(question, TEAM, SETTINGS) == [SETTINGS["orchestrator"]]


def test_a_number_question_goes_to_the_data_of_its_ecosystem():
    assert ag.rule_route(QUESTION, TEAM, SETTINGS) == ["energy_specialist"]
    genes = ag.rule_route("how many genes are in the review queue?", TEAM, SETTINGS)
    assert genes == ["genomics_specialist"]


def test_a_question_across_ecosystems_goes_to_each_specialist():
    question = "compare the market price and the ga4 sessions of last month"
    found = ag.rule_route(question, TEAM, SETTINGS)
    assert {"energy_specialist", "commerce_specialist"} <= set(found)


def test_a_name_with_a_digit_is_no_number():
    assert ag.rule_route("what is ga4 revenue?", TEAM, SETTINGS) == [
        SETTINGS["orchestrator"]
    ]


def test_unclear_words_leave_the_route_to_the_model():
    assert ag.rule_route("tell me something", TEAM, SETTINGS) == []
    assert ag.json_reply('sure: {"agents": ["x"]} done') == {"agents": ["x"]}
    assert ag.json_reply("no json") is None


# --- the check ------------------------------------------------------------------


def test_a_rounded_number_or_a_percent_of_a_share_is_grounded():
    assert ag.number_matches("81.23", {81.234})
    assert not ag.number_matches("81.3", {81.234})
    assert ag.number_matches("5.2%", {0.0523})
    assert ag.number_matches("1,234", {1234.0})


def test_dates_ids_and_list_marks_are_not_checked_numbers():
    evidence = [{"id": "E1", "status": "ok", "data": PRICE}]
    draft = "1. On 2026-11-01 the price was 81.23 EUR/MWh [E1].\n2. Nothing else."
    assert ag.check_numbers(draft, evidence, QUESTION) == []
    assert ag.check_numbers("It was 99.9 [E1].", evidence, QUESTION) == [
        "the number 99.9 is in no result"
    ]


def test_a_failed_result_cannot_be_cited():
    evidence = [{"id": "E1", "status": "denied", "data": {}}]
    assert ag.check_citations("see [E1] and [E2]", evidence) == [
        "[E1] is not a result that worked",
        "[E2] is not a result that worked",
    ]


# --- prompts --------------------------------------------------------------------


def test_a_changed_prompt_needs_a_higher_version():
    lock = {"prompts": ag.prompt_hashes(SETTINGS)}
    assert ag.prompt_problems(SETTINGS, lock) == ([], [])
    changed = copy.deepcopy(SETTINGS)
    changed["prompts"]["answer"]["text"] += " More."
    errors, _ = ag.prompt_problems(changed, lock)
    assert errors == ["answer: the text changed; bump the version"]
    changed["prompts"]["answer"]["version"] = 2
    changed["prompts"]["answer"]["changes"].append(
        {"date": "2026-12-11", "version": 2, "note": "longer"}
    )
    assert ag.prompt_problems(changed, lock) == ([], ["answer: version 1 to 2"])


def test_the_prompt_lock_is_not_written_without_yes(tmp_path, monkeypatch):
    monkeypatch.setattr(ag, "PROMPT_LOCK", tmp_path / "prompts.lock.json")
    assert ag.lock_prompts(SETTINGS, ask=lambda _prompt: "n") == 1
    assert not ag.PROMPT_LOCK.exists()
    assert ag.lock_prompts(SETTINGS, ask=lambda _prompt: "yes") == 0
    assert ag.lock_prompts(SETTINGS, ask=lambda _prompt: "n") == 0


def answers(*replies: str):
    """An ask function that gives the replies in order, then empty lines."""
    left = list(replies)
    return lambda _prompt: left.pop(0) if left else ""


def test_the_command_stops_when_the_tool_contracts_stop(tmp_path, monkeypatch):
    monkeypatch.setattr(ag, "PROMPT_LOCK", tmp_path / "prompts.lock.json")
    monkeypatch.setattr(ag.contracts, "main", lambda ask: 1)
    assert ag.main(answers("yes")) == 1
    assert not ag.PROMPT_LOCK.exists()


def test_the_command_locks_the_prompts_and_an_empty_question_ends_it(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.setattr(ag, "PROMPT_LOCK", tmp_path / "prompts.lock.json")
    monkeypatch.setattr(ag.contracts, "main", lambda ask: 0)
    values = {"DATABRICKS_HOST": "h.net", cm.SERVING_TOKEN_KEY: "secret"}
    monkeypatch.setattr(ag.access, "load_values", lambda: values)
    assert ag.main(answers("yes", "")) == 0
    assert ag.PROMPT_LOCK.exists()
    assert "0 question(s)" in capsys.readouterr().out


# --- whole questions ------------------------------------------------------------


def test_a_number_question_gets_a_cited_answer_with_its_trust(tmp_path):
    post = poster(
        said("", ("energy_get_metric", {"metric_key": "average_market_price"})),
        said("The mean price was 81.23 EUR/MWh on 2026-11-01 [E1]."),
        said("Observed facts\nThe price was 81.23 EUR/MWh [E1].\nMetrics\nnone"),
        said('{"unsupported_cause": false, "sentences": []}'),
    )
    session = Session({"energy_get_metric": PRICE})
    rt = runtime(tmp_path, post, session)
    result = anyio.run(ag.run_question, rt, QUESTION)
    assert result["grounded"]
    assert "[E1] energy_get_metric by energy_specialist: ok" in result["answer"]
    trust = "[E1] average_market_price: trust warn, failed checks freshness"
    assert trust in result["answer"]
    called = {"metric_key": "average_market_price"}
    assert session.calls == [("energy_get_metric", called)]
    record = result["record"]
    assert record["agents"] == ["energy_specialist"] and record["route"] == "rule"
    assert QUESTION not in json.dumps(record)
    assert record["prompt_tokens"] == 40
    assert (tmp_path / "tool_calls").is_dir()
    assert [step["step"] for step in record["steps"]] == [
        "Choosing the energy data",
        "Reading the energy data",
        "Summing up the energy data",
        "Writing the answer",
        "Checking the answer",
    ]
    line = ag.summary_line(record, 26.4)
    assert line == "answered in 26 s, 1 agent(s), 1 tool call(s)"


def test_the_status_line_is_cleared_after_each_step(tmp_path):
    shown: list[str] = []
    post = poster(said("One row per day."), said("", finish="length"))
    rt = runtime(tmp_path, post, Session({}))
    rt.say = shown.append
    question = "what is the grain of the renewable share metric?"
    anyio.run(ag.run_question, rt, question)
    assert shown[0].strip()[0] in ag.SPINNER
    assert "Choosing the knowledge base" in shown[0]
    assert shown[-1] == ""
    assert [step["step"] for step in rt.steps] == [
        "Choosing the knowledge base",
        "Writing the answer",
    ]


def test_a_number_without_a_result_ends_in_no_grounded_answer(tmp_path):
    post = poster(
        said("", ("energy_get_metric", {"metric_key": "average_market_price"})),
        said("The mean price was 81.23 EUR/MWh [E1]."),
        said("Observed facts\nThe price rose by 99.9 EUR/MWh [E1]."),
    )
    rt = runtime(tmp_path, post, Session({"energy_get_metric": PRICE}))
    result = anyio.run(ag.run_question, rt, QUESTION)
    assert not result["grounded"]
    assert result["answer"].startswith(ag.NO_ANSWER)
    assert "99.9" in result["answer"]
    assert len(post.sent) == 3


def test_a_route_reply_without_a_listed_agent_ends_the_question(tmp_path):
    post = poster(said('{"agents": ["nobody"]}'))
    rt = runtime(tmp_path, post, Session({}))
    result = anyio.run(ag.run_question, rt, "tell me something")
    assert not result["grounded"]
    assert "the question fits no agent" in result["answer"]
    assert result["record"]["route"] == "model"


def test_an_answer_cut_at_the_token_limit_is_named(tmp_path):
    post = poster(
        said("", ("energy_get_metric", {"metric_key": "average_market_price"})),
        said("The mean price was 81.23 EUR/MWh [E1]."),
        said("", finish="length"),
    )
    rt = runtime(tmp_path, post, Session({"energy_get_metric": PRICE}))
    result = anyio.run(ag.run_question, rt, QUESTION)
    limit = SETTINGS["max_tokens"]
    assert f"reached its limit of {limit} tokens" in result["answer"]
    assert result["record"]["model_calls"][-1]["finish_reason"] == "length"


def test_a_failed_tool_call_keeps_its_message(tmp_path):
    # the energy specialist has no grant on the genomics tools
    post = poster(
        said("", ("genomics_get_metric", {"metric_key": "gene_count"})),
        said("", finish="length"),
    )
    session = Session({})
    rt = runtime(tmp_path, post, session)
    result = anyio.run(ag.run_question, rt, QUESTION)
    assert not result["grounded"] and session.calls == []
    assert "Failed tool calls:" in result["answer"]
    failed = result["record"]["results"][0]
    assert failed["status"] == "denied" and failed["message"]


# --- the command and the guide --------------------------------------------------


def guide_run(*replies: str) -> tuple[str | None, list[str], ag.Guide]:
    shown: list[str] = []
    guide = ag.Guide.from_registry(SETTINGS)
    return guide.run(answers(*replies), shown.append), shown, guide


def test_the_guide_writes_the_question_and_returns_to_its_screen():
    question, shown, guide = guide_run("1", "renew", "1", "4", "1")
    expected = "what does the renewable share metric mean, and what is its grain?"
    assert question == expected
    assert any("energy > topics" in line and "page 1 of" in line for line in shown)
    assert guide.screen()[0] == "energy > renewable share"


def test_the_guide_shows_at_most_one_page_and_goes_back():
    page = SETTINGS["guide"]["page_size"]
    question, shown, guide = guide_run("1", "n", "b", "x")
    assert question is None and guide.path == []
    first = next(n for n, line in enumerate(shown) if "energy > topics" in line)
    listed = shown[first + 1 : first + 1 + page + 1]
    assert [line.startswith("  ") for line in listed] == [True] * page + [False]
    assert any("page 2 of" in line for line in shown)
    assert sum(line.strip() == "areas" for line in shown) == 2


def test_the_trust_question_asks_for_the_values():
    guide = ag.Guide.from_registry(SETTINGS)
    dated = dict(guide.kinds(an.BINDINGS["energy"]["price_volatility"]))
    undated = dict(guide.kinds(an.BINDINGS["genomics"]["gene_count"]))
    label = "how far the data can be trusted"
    assert dated[label] == (
        "how far can the price volatility values of the last 30 days be trusted?"
    )
    assert undated[label] == "how far can the gene count values be trusted?"


def test_the_guide_has_an_area_for_each_ecosystem_and_the_tool_areas():
    names = [area.name for area in ag.Guide.from_registry(SETTINGS).areas]
    assert names[: len(an.DOMAINS)] == list(an.DOMAINS)
    assert set(SETTINGS["guide"]["areas"].values()) <= set(names)


@pytest.mark.parametrize("word", ["e", "x", "exit", "quit"])
def test_an_exit_word_ends_the_command(tmp_path, monkeypatch, capsys, word):
    monkeypatch.setattr(ag, "PROMPT_LOCK", tmp_path / "prompts.lock.json")
    monkeypatch.setattr(ag.contracts, "main", lambda ask: 0)
    values = {"DATABRICKS_HOST": "h.net", cm.SERVING_TOKEN_KEY: "secret"}
    monkeypatch.setattr(ag.access, "load_values", lambda: values)
    assert ag.main(answers("yes", word)) == 0
    assert "0 question(s)" in capsys.readouterr().out


def test_the_run_record_is_one_line_per_question(tmp_path):
    record = {"timestamp": "2026-12-10T10:00:00.000+00:00", "trace_id": "t"}
    path = ag.write_record(record, tmp_path)
    ag.write_record(record, tmp_path)
    assert path.name == "agent_runs_2026-12-10.jsonl"
    assert len(path.read_text(encoding="utf-8").splitlines()) == 2


def test_the_hosted_settings_need_the_serving_token():
    with pytest.raises(RuntimeError, match=cm.SERVING_TOKEN_KEY):
        inf.hosted_settings({"DATABRICKS_HOST": "h.net"})
    settings = inf.hosted_settings(
        {"DATABRICKS_HOST": "h.net", cm.SERVING_TOKEN_KEY: "secret"}
    )
    assert settings.headers() == {"Authorization": "Bearer secret"}
