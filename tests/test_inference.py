"""Unit tests for the language model layer: config, calls, fallback, router, tools,
tool choice scoring, model choice, local servers and findings.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: December 2026
"""

from __future__ import annotations

import hashlib
import json
import tarfile

import pytest
import requests

from ai import inference as inf
from ai.knowledge import quality as ql
from ai.mcp_servers import contracts

pytestmark = [pytest.mark.unit, pytest.mark.ai]

CONFIG = inf.load_config()
SETTINGS = inf.Settings(host="https://example.invalid", headers=dict)
FAST = {**CONFIG, "limits": {**CONFIG["limits"], "attempts": 2, "backoff_seconds": 0}}


class Response:
    def __init__(self, status: int, body: object = None, text: str = "") -> None:
        self.status_code = status
        self._body = body
        self.text = text

    def json(self) -> object:
        if self._body is None:
            raise ValueError("no body")
        return self._body


def answer(*tools: str, content: object = "") -> dict:
    calls = [
        {"id": f"c{n}", "function": {"name": t, "arguments": '{"metric_key": "x"}'}}
        for n, t in enumerate(tools)
    ]
    message = {"content": content, "tool_calls": calls}
    return {"choices": [{"message": message}], "usage": {"prompt_tokens": 9}}


def poster(*responses):
    """A post function that returns or raises the given items in order."""
    left = list(responses)
    sent = []

    def post(url, **kwargs):
        sent.append((url, kwargs["json"]))
        item = left.pop(0)
        if isinstance(item, Exception):
            raise item
        return item

    post.sent = sent
    return post


# --- configuration --------------------------------------------------------------


def test_the_config_names_known_backends_and_roles():
    assert inf.fallback_chain(CONFIG, "main") == ["main", "fallback"]
    assert inf.fallback_chain(CONFIG, "tests") == ["tests", "main", "fallback"]
    hosted = {r["name"] for r in CONFIG["roles"].values() if r["backend"] == "hosted"}
    assert hosted <= set(CONFIG["candidates"])


def test_a_role_with_an_unknown_backend_is_refused(tmp_path):
    bad = {**CONFIG, "roles": {"main": {"backend": "nowhere", "name": "m"}}}
    path = tmp_path / "inference.yml"
    path.write_text(json.dumps(bad), encoding="utf-8")
    with pytest.raises(ValueError, match="role main"):
        inf.load_config(path)


def test_the_endpoint_of_each_backend_kind():
    hosted = inf.ModelRef("main", "hosted", "m")
    local = inf.ModelRef("local", "llamacpp", "m")
    assert inf.endpoint_url(CONFIG, hosted, inf.Settings(host="h.net")) == (
        "https://h.net/serving-endpoints/m/invocations"
    )
    assert inf.endpoint_url(CONFIG, local, SETTINGS).endswith(
        ":8000/v1/chat/completions"
    )
    assert inf.request_body(CONFIG, local, [], None)["model"] == "m"


def test_the_text_steps_go_to_the_writer_and_then_the_chain():
    assert inf.route(CONFIG, "summary") == inf.route(CONFIG, "answer") == "writer"
    assert inf.route(CONFIG, "check") not in ("writer", inf.route(CONFIG, "answer"))
    assert inf.fallback_chain(CONFIG, "writer") == ["writer", "main", "fallback"]


def cut_reply(content: object = "") -> dict:
    body = answer(content=content)
    body["choices"][0]["finish_reason"] = "length"
    return body


def test_a_reply_cut_before_any_text_goes_to_the_next_model():
    post = poster(Response(200, cut_reply()), Response(200, answer(content="ok")))
    replies = inf.call(FAST, "main", [], SETTINGS, post=post, sleep=lambda _: None)
    assert [r.finish_reason for r in replies] == ["length", None]
    assert replies[-1].text == "ok"
    assert replies[-1].model == CONFIG["roles"]["fallback"]["name"]
    # a cut reply that has text is kept
    post = poster(Response(200, cut_reply("part")))
    replies = inf.call(FAST, "main", [], SETTINGS, post=post, sleep=lambda _: None)
    assert len(replies) == 1 and replies[0].text == "part"


def test_floats_are_rounded_for_the_model_and_small_values_keep_their_digits():
    data = {
        "value": 230.58110482638878,
        "share": 0.4331477281398354,
        "frequency": 0.000312345,
        "count": 7,
        "flag": True,
        "rows": [{"v": 1.23456}, None, "81.23456"],
    }
    assert inf.rounded(data, 3) == {
        "value": 230.581,
        "share": 0.433,
        "frequency": 0.000312,
        "count": 7,
        "flag": True,
        "rows": [{"v": 1.235}, None, "81.23456"],
    }
    assert inf.rounded(0.0, 3) == 0
    whole = inf.rounded(252556.0, 3)
    assert whole == 252556 and isinstance(whole, int)
    assert json.dumps(inf.rounded({"count": 595.0}, 3)) == '{"count": 595}'


def test_the_tool_message_rounds_only_with_digits():
    class Item:
        def model_dump(self, mode):
            return {"value": 230.58110482638878}

    reply = inf.Reply("m", "hosted", inf.OK)
    reply.tool_calls = [{"id": "c0", "name": "t", "arguments": {}}]
    full = inf.tool_messages(reply, [Item()])[1]["content"]
    short = inf.tool_messages(reply, [Item()], 3)[1]["content"]
    assert "230.58110482638878" in full and json.loads(short) == {"value": 230.581}
    seen = inf.tool_messages(reply, [Item()], 3, view=lambda data: [data])
    assert json.loads(seen[1]["content"]) == [{"value": 230.581}]


def test_the_router_uses_its_rule_until_enough_checked_examples():
    assert inf.route(CONFIG, "tool_choice") == "main"
    assert inf.route(CONFIG, "something else") == CONFIG["router"]["default"]
    assert not inf.learned_router_allowed(CONFIG, 199)
    assert inf.learned_router_allowed(CONFIG, 200)


# --- one call -------------------------------------------------------------------


def test_a_reply_keeps_the_text_parts_and_the_tool_calls():
    content = [{"type": "reasoning", "summary": []}, {"type": "text", "text": "ok"}]
    post = poster(Response(200, answer("energy_get_metric", content=content)))
    ref = inf.model_ref(CONFIG, "main")
    reply = inf.chat(CONFIG, ref, [], SETTINGS, tools=[{"x": 1}], post=post)
    assert reply.status == inf.OK and reply.text == "ok"
    assert reply.tool_calls[0]["name"] == "energy_get_metric"
    assert reply.tool_calls[0]["arguments"] == {"metric_key": "x"}
    assert post.sent[0][1]["tool_choice"] == "auto"


def test_bad_arguments_are_marked_and_not_passed_on():
    calls = inf.parse_tool_calls([{"function": {"name": "t", "arguments": "{bad"}}])
    assert calls[0]["arguments"] == {} and not calls[0]["valid_arguments"]


def test_failures_are_classified_and_never_raised():
    ref = inf.model_ref(CONFIG, "main")
    busy = inf.chat(CONFIG, ref, [], SETTINGS, post=poster(Response(429, text="busy")))
    assert busy.status == inf.FAILED and busy.transient
    wrong = inf.chat(CONFIG, ref, [], SETTINGS, post=poster(Response(400, text="no")))
    assert not wrong.transient
    late = inf.chat(CONFIG, ref, [], SETTINGS, post=poster(requests.Timeout()))
    assert late.error == "timeout" and late.transient
    empty = inf.chat(CONFIG, ref, [], SETTINGS, post=poster(Response(200, {})))
    assert empty.status == inf.FAILED and not empty.transient


def test_a_token_in_an_error_is_redacted():
    text = "rejected dapi0123456789abcdef0123"
    ref = inf.model_ref(CONFIG, "main")
    reply = inf.chat(CONFIG, ref, [], SETTINGS, post=poster(Response(401, text=text)))
    assert "dapi0123456789abcdef0123" not in reply.error


def test_the_chain_retries_then_falls_back():
    post = poster(
        Response(503, text="down"),
        Response(503, text="down"),
        Response(200, answer()),
    )
    replies = inf.call(FAST, "main", [], SETTINGS, post=post, sleep=lambda _: None)
    assert [r.model for r in replies] == [
        CONFIG["roles"]["main"]["name"],
        CONFIG["roles"]["main"]["name"],
        CONFIG["roles"]["fallback"]["name"],
    ]
    assert replies[-1].status == inf.OK


# --- tools ----------------------------------------------------------------------


def test_the_tool_specs_are_the_active_tools_with_plain_schemas():
    lock = contracts.read_lock()
    specs = inf.tool_specs(lock)
    active = {n for n, e in lock["tools"].items() if e["status"] == "active"}
    assert {s["function"]["name"] for s in specs} == active
    text = json.dumps(specs)
    assert '"title"' not in text and '{"type": "null"}' not in text


def test_an_optional_value_loses_its_null_option():
    schema = {"anyOf": [{"type": "string"}, {"type": "null"}], "default": None}
    assert inf.plain_schema(schema) == {"type": "string", "default": None}
    both = {"anyOf": [{"type": "string"}, {"type": "integer"}]}
    assert inf.plain_schema(both) == both


def test_tool_messages_pair_each_call_with_its_evidence():
    class Evidence:
        def model_dump(self, mode):
            return {"status": "ok"}

    reply = inf.Reply(
        "m",
        "hosted",
        inf.OK,
        tool_calls=inf.parse_tool_calls(
            [{"id": "a", "function": {"name": "t", "arguments": "{}"}}]
        ),
    )
    messages = inf.tool_messages(reply, [Evidence()])
    assert messages[1] == {
        "role": "tool",
        "tool_call_id": "a",
        "content": '{"status": "ok"}',
    }


# --- tool choice ----------------------------------------------------------------


def test_the_tool_questions_name_existing_tools_and_cover_every_kind():
    question_set = inf.tool_questions()
    kinds = {q.kind for q in question_set.questions if q.kind}
    assert kinds == set(inf.TOOL_KINDS)
    assert any(q.cls == ql.NEGATIVE for q in question_set.questions)
    assert {q.split for q in question_set.questions} == {ql.TUNE, ql.HOLDOUT}


def test_an_unknown_tool_class_is_refused(tmp_path):
    path = tmp_path / "questions.yml"
    path.write_text(
        "corpus: tools\nversion: 1\nquestions:\n- id: q001\n  class: guess\n"
        "  kind: energy\n  expected_unit_id: energy_get_metric\n  text: x\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="unknown class"):
        inf.tool_questions(path)


def question(qid: str, expected: str | None) -> ql.Question:
    cls = "metric_series" if expected else ql.NEGATIVE
    return ql.Question(qid, "text", cls, "energy" if expected else None, expected)


def test_only_the_first_tool_counts_and_a_failed_call_never_passes():
    ok = inf.Reply("m", "hosted", inf.OK, tool_calls=[{"name": "b"}, {"name": "a"}])
    assert inf.tool_outcome(question("q001", "a"), ok, "m").ranks == {"m": None}
    assert inf.tool_outcome(question("q001", "b"), ok, "m").ranks == {"m": 1}
    failed = inf.Reply("m", "hosted", inf.FAILED)
    assert inf.tool_outcome(question("q002", None), failed, "m").no_match == {
        "m": False
    }
    silent = inf.Reply("m", "hosted", inf.OK)
    assert inf.tool_outcome(question("q002", None), silent, "m").no_match == {"m": True}


def evaluated(answers: dict[str, list[str]]) -> dict:
    """An 'all' record of model m, one question per entry (None: negative)."""
    questions = [question(qid, (tools or [None])[0]) for qid, tools in answers.items()]
    question_set = ql.QuestionSet("tools", 1, questions)
    ref = inf.ModelRef("candidate", "hosted", "m")
    outcomes, rows = [], []
    for q in questions:
        reply = inf.Reply(
            "m",
            "hosted",
            inf.OK,
            tool_calls=[{"name": q.expected_unit_id, "valid_arguments": True}]
            if q.expected_unit_id
            else [],
        )
        outcomes.append(inf.tool_outcome(q, reply, "m"))
        rows.append(inf.call_row(q, [reply]))
    return inf.tool_run_record(
        ref, "all", outcomes, rows, question_set, inf.FINAL, False
    )


def test_the_knowledge_gate_judges_a_tool_run():
    run = evaluated({f"q{n:03d}": ["energy_get_metric"] for n in range(1, 10)})
    holdout = inf.of_split(run, ql.HOLDOUT)
    assert holdout["outcomes"] and all(
        o["split"] == ql.HOLDOUT for o in holdout["outcomes"]
    )
    checks = inf.gate(holdout, None)
    assert checks[0]["passed"] and ql.misses(holdout, "m") == set()
    found = inf.summary(holdout, checks)
    assert found["right_first_tool"] == found["positive"] and found["gate_passed"]


def test_failed_calls_fail_the_gate():
    run = evaluated({"q001": ["energy_get_metric"]})
    run["calls"][0]["status"] = inf.FAILED
    assert any(c["passed"] is False for c in inf.gate(run, None))


def test_the_choice_prefers_the_gate_then_the_rates():
    def one(model, passed, right, median=100, backend="hosted"):
        return {
            "model": model,
            "backend": backend,
            "questions": 10,
            "positive": 8,
            "right_first_tool": right,
            "negative": 2,
            "no_tool": 2,
            "failed_calls": 0,
            "median_ms": median,
            "gate_passed": passed,
        }

    summaries = [
        one("a", False, 8),
        one("b", True, 7),
        one("c", True, 7, 50),
        one("local", True, 8, 10, "llamacpp"),
    ]
    choice = inf.choose_models(summaries, inf.PROVISIONAL)
    assert (choice["main"], choice["fallback"]) == ("c", "b")
    assert choice["basis"] == inf.PROVISIONAL and "local" not in choice["order"]


def test_a_question_set_with_waiting_questions_is_provisional():
    waiting = ql.QuestionSet("tools", 1, [question("q001", "a")])
    assert inf.questions_to_ask(waiting)[1] == inf.PROVISIONAL


# --- local servers and findings -------------------------------------------------


class Process:
    def __init__(self, code=None):
        self.code = code

    def poll(self):
        return self.code


def test_a_stopped_server_is_not_ready():
    backend = CONFIG["backends"]["llamacpp"]
    assert not inf.wait_ready(backend, Process(1), 30, get=None, sleep=lambda _: None)
    ready = inf.wait_ready(
        backend, Process(), 30, get=lambda *a, **k: Response(200), sleep=lambda _: None
    )
    assert ready


def test_the_serve_arguments_name_the_model_and_the_port():
    arguments = inf.serve_arguments(CONFIG["backends"]["llamacpp"], "/m", "small")
    assert "/m/SmolLM3-Q4_K_M.gguf" in arguments
    assert "small" in arguments and "8000" in arguments


class Archive:
    def __init__(self, content):
        self.content = content

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def raise_for_status(self):
        pass

    def iter_content(self, _):
        yield self.content


def release(tmp_path):
    program = tmp_path / "llama-server"
    program.write_bytes(b"program")
    packed = tmp_path / "release.tar.gz"
    with tarfile.open(packed, "w:gz") as archive:
        archive.add(program, "release/llama-server")
    content = packed.read_bytes()
    return content, {
        "binary": "release/llama-server",
        "archive": {
            "url": "https://host/release.tar.gz",
            "sha256": hashlib.sha256(content).hexdigest(),
        },
    }


def test_the_server_release_is_unpacked_and_started_once(tmp_path, monkeypatch):
    content, backend = release(tmp_path)
    monkeypatch.setattr(inf, "add_openmp_library", lambda folder: None)
    calls = []
    binary = inf.install_backend(
        "llamacpp",
        backend,
        tmp_path / "work",
        5,
        run=lambda arguments, **_: calls.append(arguments),
        get=lambda *a, **k: Archive(content),
    )
    assert binary.read_bytes() == b"program"
    assert calls == [[str(binary), "--version"]]


def test_a_release_with_another_hash_is_not_unpacked(tmp_path):
    _, backend = release(tmp_path)
    with pytest.raises(ValueError, match="sha256"):
        inf.install_backend(
            "llamacpp",
            backend,
            tmp_path / "work",
            5,
            get=lambda *a, **k: Archive(b"other"),
        )
    assert not (tmp_path / "work" / "llamacpp" / "release").exists()


def test_a_failed_install_keeps_the_last_error_lines(tmp_path, monkeypatch):
    def fail(*_):
        raise inf.subprocess.CalledProcessError(1, "pip", "one\nERROR: no wheel")

    monkeypatch.setattr(inf, "install_backend", fail)
    row, found = inf.evaluate_local(CONFIG, "llamacpp", "/m", [], [], tmp_path)
    assert found is None and row["step"] == "install"
    assert "ERROR: no wheel" in row["detail"]


def test_a_server_log_keeps_the_first_error_lines_and_the_last_lines(tmp_path):
    log = tmp_path / "server.log"
    lines = ["start", "ERROR root cause", *[f"trace {n}" for n in range(30)], "end"]
    log.write_text("\n".join(lines), encoding="utf-8")
    text = inf.log_tail(log)
    assert "ERROR root cause" in text and "end" in text and "trace 5" not in text
    assert inf.log_tail(tmp_path / "missing.log") == ""


def test_a_server_log_puts_the_exception_before_warnings_and_error_words(tmp_path):
    log = tmp_path / "server.log"
    lines = [
        "api_server.py:24: DeprecationWarning: unsupported in a future version",
        *[f"\x1b[31mERROR\x1b[0m [core.py:1] frame {n}" for n in range(10)],
        "\x1b[31mERROR\x1b[0m [core.py:1] ValueError: root cause",
        *[f"trace {n}" for n in range(30)],
        "RuntimeError: Engine core initialization failed.",
    ]
    log.write_text("\n".join(lines), encoding="utf-8")
    text = inf.log_tail(log)
    assert text.startswith("ERROR [core.py:1] ValueError: root cause")
    assert "RuntimeError" in text and "Warning" not in text and "frame 0" not in text


def test_the_findings_hold_every_section():
    run = evaluated({"q001": ["energy_get_metric"], "q002": []})
    holdout = inf.of_split(run, ql.HOLDOUT)
    checks = inf.gate(holdout, None)
    record = {
        "run_id": "r",
        "created": "now",
        "question_set": "v1",
        "basis": inf.FINAL,
        "hosted": [
            {
                "model": "m",
                "status": inf.OK,
                "latency_ms": 5,
                "tool_call": True,
                "error": "",
            }
        ],
        "summaries": [inf.summary(holdout, checks)],
        "runs": [run],
        "holdout_runs": [holdout],
        "gates": {"hosted:m": checks},
        "local": [{"backend": "llamacpp", "status": inf.FAILED, "detail": "x"}],
        "choice": inf.choose_models([inf.summary(holdout, checks)], inf.FINAL),
        "configured": "main=m",
    }
    text = inf.render_findings(record)
    for heading in (
        "Hosted model check",
        "Gate checks",
        "Local backends",
        "Model choice",
    ):
        assert f"## {heading}" in text
