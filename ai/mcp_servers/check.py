"""The one check of the tool servers: the access boundary, every tool, wrong calls.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: October 2026

Three parts, in this order:

1. Boundary. For each server that reads Databricks, connect with its own token, read
   one row of each table it may read, then try tables it must not read; Databricks
   must refuse those. The matrix goes to `src/findings/tools_findings/boundary.md`,
   which is not committed.
2. Tools. Start each server, compare `tools/list` with `servers.yml` and call each
   tool through `invoke_tool` with a small request; then two wrong calls: an argument
   that does not exist (expected `invalid_arguments`) and an agent without a grant
   (expected `denied`, no server starts).
3. Definitions. Compare `metrics.yml` with the live `metric_definition` rows.

Parts 2 and 3 go to `src/findings/tools_findings/tools.md`. Limits: 30 s per boundary
query, 60 s to start a server, 60 s per tool call (120 s for the knowledge tool),
three attempts at most. The first failed allowed read stops a principal. The log
lines of the run go to `logs/tool_calls/` (not tracked).

Usage (repository root):
    python -m ai.mcp_servers.check
"""

from __future__ import annotations

import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import anyio

from ai.mcp_servers import access, invoke
from ai.tools import analytics as an
from ai.tools import common as cm
from databricks import sql

REPO_ROOT = Path(__file__).resolve().parents[2]
FINDINGS_DIR = REPO_ROOT / "src" / "findings" / "tools_findings"
BOUNDARY_FINDINGS = FINDINGS_DIR / "boundary.md"
TOOL_FINDINGS = FINDINGS_DIR / "tools.md"
BOUNDARY_TIMEOUT = 30
DENIED = (
    "insufficient_permissions",
    "permission_denied",
    "does not have",
    "not authorized",
    "permission denied",
)

# --- the tables of the boundary check (a test compares them with servers.yml) ---

OTHER_LAYERS = (
    ("bronze", "dwd_measurement"),
    ("ml_datasets_shared", "dataset_manifest"),
    ("shared_conformed", "dim_date"),
)
_SHARED = (
    ("shared_conformed", "metric_definition"),
    ("quality", "quality_audit_log"),
)
CHECKS = {
    "energy_tools": {
        "allowed": (("energy_analytics", "market_price_daily"), *_SHARED),
        "refused": (
            ("quality", "quarantine"),
            ("energy_silver", "energy_component"),
            ("energy_gold", "capacity_plan"),
            ("commerce_analytics", "ga4_demand_daily"),
            ("ml_models", "model_registry"),
            *OTHER_LAYERS,
        ),
    },
    "commerce_tools": {
        "allowed": (("commerce_analytics", "ga4_demand_daily"), *_SHARED),
        "refused": (
            ("quality", "quarantine"),
            ("commerce_silver", "commerce_event"),
            ("commerce_gold", "commerce_event"),
            ("energy_analytics", "market_price_daily"),
            ("ml_models", "model_registry"),
            *OTHER_LAYERS,
        ),
    },
    "genomics_tools": {
        "allowed": (("genomics_analytics", "gene_prioritization"), *_SHARED),
        "refused": (
            ("quality", "quarantine"),
            ("genomics_gold", "gene_profile"),
            ("energy_analytics", "market_price_daily"),
            ("commerce_analytics", "ga4_demand_daily"),
            ("ml_models", "model_registry"),
            *OTHER_LAYERS,
        ),
    },
    "ml_tools": {
        "allowed": (
            ("ml_models", "model_registry"),
            ("ml_models", "monitoring_results"),
            ("ml_models", "model_predictions"),
            ("ml_models", "flags"),
        ),
        "refused": (
            ("quality", "quality_audit_log"),
            ("energy_analytics", "market_price_daily"),
            ("commerce_analytics", "ga4_demand_daily"),
            ("energy_gold", "capacity_plan"),
            ("energy_ml_datasets", "dataset_unit"),
            *OTHER_LAYERS,
        ),
    },
    "dq_tools": {
        "allowed": (
            ("quality", "quality_audit_log"),
            ("quality", "quarantine"),
            ("quality", "pipeline_watermarks"),
            ("quality", "field_class_registry"),
        ),
        "refused": (
            ("ml_models", "model_registry"),
            ("energy_analytics", "market_price_daily"),
            ("commerce_analytics", "ga4_demand_daily"),
            ("energy_gold", "capacity_plan"),
            *OTHER_LAYERS,
        ),
    },
}

# --- the calls of the tool check ------------------------------------------------

REPEAT_FIRST_CALL = ("knowledge_tools",)

DEFAULT_CALLS: dict[str, list[tuple[str, dict]]] = {
    "energy_tools": [
        ("energy_analyse_market_conditions", {"market_area_code": "de_lu"}),
        ("energy_analyse_weather_conditions", {"location_key": "*"}),
        ("energy_compare_periods", {"metric_key": "average_market_price"}),
        (
            "energy_get_metric",
            {
                "metric_key": "average_market_price",
                "filters": {"market_area_code": "de_lu"},
                "limit": 10,
            },
        ),
        ("energy_get_metric", {"metric_key": "site_energy_consumption", "limit": 10}),
    ],
    "commerce_tools": [
        ("commerce_compare_periods", {"metric_key": "ga4_sessions"}),
        ("commerce_get_metric", {"metric_key": "rees46_event_demand", "limit": 10}),
    ],
    "genomics_tools": [
        ("genomics_get_metric", {"metric_key": "review_queue_variant_count"}),
    ],
    "ml_tools": [
        ("ml_read_model_card", {"task_id": "price_daily.price"}),
        ("ml_read_monitoring", {"task_id": "lapse_ga4.return", "limit": 5}),
        (
            "ml_read_monitoring",
            {"task_id": "lapse_ga4.return", "kind": "flags", "limit": 5},
        ),
        (
            "ml_read_predictions",
            {"task_id": "session_purchase_rees46.purchase", "limit": 5},
        ),
    ],
    "dq_tools": [
        ("dq_read_field_class", {"limit": 5}),
        ("dq_read_quality_log", {"source": "smard", "limit": 5}),
        ("dq_read_quarantine", {"source_system": "dwd", "limit": 3}),
        ("dq_read_watermarks", {"source": "smard", "limit": 5}),
    ],
    "cross_ecosystem_tools": [],
    "knowledge_tools": [
        (
            "knowledge_retrieve",
            {"query": "what is the grain of the average market price metric", "k": 3},
        ),
    ],
}


@dataclass
class Access:
    server: str
    table: str
    expected: str
    result: str
    note: str = ""

    @property
    def good(self) -> bool:
        return self.result == self.expected

    def text(self) -> str:
        mark = "ok  " if self.good else "FAIL"
        return f"{mark} {self.server:15} {self.expected:8} {self.table:50} {self.note}"


@dataclass
class Call:
    server: str
    tool: str
    expected: str
    status: str
    rows: str = "-"
    millis: int = 0
    retries: int = 0
    trust: str = "-"
    untrusted: str = "-"
    note: str = ""

    @property
    def good(self) -> bool:
        return self.status == self.expected

    def text(self) -> str:
        mark = "ok  " if self.good else "FAIL"
        return (
            f"{mark} {self.server:22} {self.tool:34} {self.status:18} "
            f"rows {self.rows:>4} {self.millis:7} ms  trust {self.trust:7} {self.note}"
        )


# --- boundary -------------------------------------------------------------------


def read_one(connection, catalog: str, schema: str, table: str) -> str | None:
    """None when one row was read; the error text when the read failed."""
    cursor = connection.cursor()
    try:
        cursor.execute(f"SELECT * FROM `{catalog}`.`{schema}`.`{table}` LIMIT 1")
        cursor.fetchall()
    except Exception as exc:
        return f"{type(exc).__name__}: {exc}"
    finally:
        cursor.close()
    return None


def classify(error: str | None) -> str:
    if error is None:
        return "read"
    if any(word in error.lower() for word in DENIED):
        return "refused"
    return "error"


def check_access(server: str, values: dict[str, str]) -> list[Access]:
    key = cm.TOKEN_KEYS[server]
    token = values.get(key)
    if not token:
        return [Access(server, "-", "read", "error", f".env has no {key}")]
    catalog = values.get("DATABRICKS_CATALOG") or cm.CATALOG
    connection = sql.connect(
        server_hostname=values["DATABRICKS_HOST"].removeprefix("https://").rstrip("/"),
        http_path=values["DATABRICKS_HTTP_PATH"],
        access_token=token,
        session_configuration={"STATEMENT_TIMEOUT": str(BOUNDARY_TIMEOUT)},
    )
    rows: list[Access] = []
    try:
        for expected, wanted in (("read", "allowed"), ("refused", "refused")):
            for schema, table in CHECKS[server][wanted]:
                error = read_one(connection, catalog, schema, table)
                result = classify(error)
                note = ""
                if result != expected:
                    note = cm.clean_text(cm.redact(str(error), [token]), 120)
                rows.append(Access(server, f"{schema}.{table}", expected, result, note))
                print(rows[-1].text(), flush=True)
                if expected == "read" and result != "read":
                    return rows
    finally:
        connection.close()
    return rows


def boundary(values: dict[str, str]) -> list[Access]:
    rows: list[Access] = []
    for server in CHECKS:
        print(f"== boundary {server}", flush=True)
        try:
            rows += check_access(server, values)
        except Exception as exc:
            rows.append(Access(server, "-", "read", "error", type(exc).__name__))
            print(rows[-1].text(), flush=True)
    return rows


# --- tools ----------------------------------------------------------------------


def call_row(server: str, tool: str, expected: str, result) -> Call:
    notes = []
    if result.error:
        notes.append(f"{result.error.code}: {result.error.message}")
    if result.as_of:
        notes.append(f"as_of {result.as_of}")
    return Call(
        server=server,
        tool=tool,
        expected=expected,
        status=result.status,
        rows="-" if result.row_count is None else str(result.row_count),
        millis=result.duration_ms,
        retries=result.retry_attempt,
        trust=result.trust.status if result.trust else "-",
        untrusted=",".join(result.untrusted_fields) or "-",
        note=cm.clean_text("; ".join(notes), 160),
    )


def stranger(server: str) -> str | None:
    """An agent of servers.yml that has no grant to this server, if there is one."""
    scopes = cm.load_scopes()
    agents = sorted(
        {a for scope in scopes.values() for a in scope.allowed_agents}
        - set(scopes[server].allowed_agents)
    )
    return agents[0] if agents else None


async def listed_tools(server: str, values: dict[str, str]) -> Call:
    """Start a server and compare its tool list with servers.yml."""
    scope = cm.load_scopes()[server]
    env = access.spawn_env(scope.allowed_agents[0], server, values)
    async with (
        invoke.stdio_client(invoke.server_params(server, env)) as (read, write),
        invoke.ClientSession(read, write) as session,
    ):
        with anyio.fail_after(invoke.START_SECONDS):
            await session.initialize()
            names = [tool.name for tool in (await session.list_tools()).tools]
    same = names == list(scope.tools)
    return Call(
        server,
        "(tools/list)",
        "ok",
        "ok" if same else "differs",
        rows=str(len(names)),
        note="" if same else f"got {names}",
    )


async def check_tools(server: str, values: dict[str, str]) -> list[Call]:
    rows = [await listed_tools(server, values)]
    print(rows[-1].text(), flush=True)
    calls = DEFAULT_CALLS[server]
    if not calls:
        return rows
    scope = cm.load_scopes()[server]
    planned = [(tool, args, "ok") for tool, args in calls]
    if server in REPEAT_FIRST_CALL:
        # the second time shows the call time after the models are loaded
        planned.append(planned[0])
    planned.append((calls[0][0], {"unknown_argument": 1}, "invalid_arguments"))
    async with invoke.RunContext(scope.allowed_agents[0], values=values) as ctx:
        for tool, args, expected in planned:
            result = await invoke.invoke_tool(invoke.ToolCall(tool, args), ctx)
            rows.append(call_row(server, tool, expected, result))
            print(rows[-1].text(), flush=True)
    other = stranger(server)
    if other is not None:
        async with invoke.RunContext(other, values=values) as ctx:
            result = await invoke.invoke_tool(invoke.ToolCall(*calls[0]), ctx)
            rows.append(call_row(server, calls[0][0], "denied", result))
            print(rows[-1].text(), flush=True)
    return rows


async def tools(values: dict[str, str]) -> list[Call]:
    rows: list[Call] = []
    for server in cm.load_scopes():
        print(f"== tools {server}", flush=True)
        try:
            rows += await check_tools(server, values)
        except Exception as exc:
            note = (
                str(exc)
                if isinstance(exc, access.MissingCredential)
                else type(exc).__name__
            )
            rows.append(Call(server, "(start)", "ok", "server_failed", note=note))
            print(rows[-1].text(), flush=True)
    return rows


# --- definitions and findings ---------------------------------------------------


def definitions(values: dict[str, str]) -> list[str]:
    """metrics.yml against the live definitions, read with the token of each server."""
    problems: list[str] = []
    for ecosystem, domain in an.DOMAINS.items():
        key = cm.TOKEN_KEYS[f"{ecosystem}_tools"]
        warehouse = None
        try:
            warehouse = cm.warehouse_from_env(values, key)
            cm.set_warehouse(warehouse)
            problems += [f"{ecosystem} {p}" for p in domain.verify_bindings()]
        except Exception as exc:
            problems.append(f"{ecosystem}: the check failed ({type(exc).__name__})")
        finally:
            # an open connection fails when Python shuts down
            cm.set_warehouse(None)
            if warehouse is not None:
                warehouse.close()
    return problems


def write_findings(path: Path, title: str, body: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC")
    path.write_text(f"# {title}\n\nRun: {stamp}\n\n{body}\n", encoding="utf-8")


def table(columns: tuple[str, ...], rows: list[tuple]) -> str:
    head = f"| {' | '.join(columns)} |\n|{'---|' * len(columns)}\n"
    return head + "\n".join(f"| {' | '.join(map(str, row))} |" for row in rows)


def write_boundary(rows: list[Access]) -> None:
    body = "Each server reads with its own token. `refused` must come from Databricks."
    cells = [(r.server, r.table, r.expected, r.result, r.note) for r in rows]
    columns = ("server", "table", "expected", "result", "note")
    write_findings(
        BOUNDARY_FINDINGS,
        "Tool servers: boundary check",
        f"{body}\n\n{table(columns, cells)}",
    )


def write_tool_findings(rows: list[Call], problems: list[str]) -> None:
    columns = (
        "server",
        "tool",
        "expected",
        "status",
        "rows",
        "ms",
        "retries",
        "trust",
        "untrusted fields",
        "note",
    )
    cells = [
        (
            r.server,
            r.tool,
            r.expected,
            r.status,
            r.rows,
            r.millis,
            r.retries,
            r.trust,
            r.untrusted,
            r.note,
        )
        for r in rows
    ]
    good = sum(r.good for r in rows)
    verdict = "\n".join(f"- {p}" for p in problems) or "- none: keys and marts match"
    write_findings(
        TOOL_FINDINGS,
        "Tool servers: tool check",
        f"{table(columns, cells)}\n\n{good} of {len(rows)} lines gave the expected "
        f"status.\n\n## metrics.yml against metric_definition\n\n{verdict}",
    )


def main() -> int:
    values = access.load_values()
    missing = [k for k in access.REQUIRED_SHARED if not values.get(k)]
    if missing:
        print(f"STOP: .env has no {', '.join(missing)}")
        return 1
    reads = boundary(values)
    write_boundary(reads)
    calls = anyio.run(tools, values)
    print("== metrics.yml against metric_definition", flush=True)
    problems = definitions(values)
    for problem in problems:
        print("   ", problem)
    write_tool_findings(calls, problems)
    bad = [r for r in (*reads, *calls) if not r.good]
    print(
        f"{len(reads) + len(calls) - len(bad)} of {len(reads) + len(calls)} lines as "
        f"expected, {len(problems)} definition problem(s); written {FINDINGS_DIR}"
    )
    return 1 if bad or problems else 0


if __name__ == "__main__":
    sys.exit(main())
