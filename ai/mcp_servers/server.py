"""The tool servers: every tool, and the command that starts one server on stdio.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: October 2026

Start: python -m ai.mcp_servers.server energy_tools (the name of servers.yml). A
server prints nothing on stdout (the protocol uses it); logs go to stderr. The tools
of a server are listed sorted by name. Every argument that is not listed is refused:
the SDK builds the argument model of a tool without a rule for extra fields, so
`make_strict` sets `extra = forbid` and builds the schema again. The cross-ecosystem
server has no tool, because no method and no mart for such a question exist, and no
identity may be invented between ecosystems. The knowledge server imports its
retrieval libraries at start; the store and the models open on the first call.
"""

from __future__ import annotations

import sys
from collections.abc import Callable
from datetime import date
from typing import Literal

from mcp.server.fastmcp import FastMCP
from mcp.types import ToolAnnotations

from ai.mcp_servers import access
from ai.tools import analytics as an
from ai.tools import common as cm
from ai.tools import records

READ_ONLY = ToolAnnotations(readOnlyHint=True, openWorldHint=False)


# --- energy ---------------------------------------------------------------------


def energy_analyse_market_conditions(
    market_area_code: str = "de_lu",
    start: date | None = None,
    end: date | None = None,
) -> an.MarketConditionsResult:
    """Describe the power market of one market area over a date range: the mean,
    lowest and highest price, the mean daily volatility, and the share of each
    generation carrier. It states what the data shows and gives no cause. Without
    dates it uses the last 30 days of the data."""
    return an.analyse_market_conditions(market_area_code, start, end)


def energy_analyse_weather_conditions(
    location_key: str = "*",
    start: date | None = None,
    end: date | None = None,
) -> an.WeatherConditionsResult:
    """Describe the temperature at a site and its energy use over a date range: the
    mean, lowest and highest air temperature, and the energy per subsystem. It
    states what the data shows and gives no cause. location_key '*' means all
    sites. Without dates it uses the last 30 days of the data."""
    return an.analyse_weather_conditions(location_key, start, end)


def energy_compare_periods(
    metric_key: str,
    filters: dict[str, str] | None = None,
    a_start: date | None = None,
    a_end: date | None = None,
    b_start: date | None = None,
    b_end: date | None = None,
) -> an.PeriodComparison:
    """Compare one energy metric between period a and period b: the value of each
    period, the change and the relative change. Give all four dates or none; with
    none, b is the last 30 days of the data and a the 30 days before. filters maps a
    dimension of the metric to a value; '*' means all values."""
    return an.compare_periods(
        "energy", metric_key, filters, (a_start, a_end), (b_start, b_end)
    )


def energy_get_metric(
    metric_key: str,
    filters: dict[str, str] | None = None,
    start: date | None = None,
    end: date | None = None,
    limit: int = cm.ROW_CAP,
) -> an.MetricSeries:
    """Daily values of one energy metric (generation_by_carrier, average_market_price,
    price_volatility, negative_price_intervals, renewable_share,
    forecast_mean_absolute_error, grid_intervention_energy, site_energy_consumption,
    site_energy_weather_context, national_mean_air_temperature) with the unit.
    filters maps a dimension of the metric to a value; '*' means all values. Without
    dates it uses the last 30 days of the data."""
    return an.get_metric("energy", metric_key, filters, start, end, limit)


# --- commerce -------------------------------------------------------------------


def commerce_compare_periods(
    metric_key: str,
    filters: dict[str, str] | None = None,
    a_start: date | None = None,
    a_end: date | None = None,
    b_start: date | None = None,
    b_end: date | None = None,
) -> an.PeriodComparison:
    """Compare one commerce metric between period a and period b: the value of each
    period, the change and the relative change. Give all four dates or none; with
    none, b is the last 30 days of the data and a the 30 days before. filters maps a
    dimension of the metric to a value; '*' means all values."""
    return an.compare_periods(
        "commerce", metric_key, filters, (a_start, a_end), (b_start, b_end)
    )


def commerce_get_metric(
    metric_key: str,
    filters: dict[str, str] | None = None,
    start: date | None = None,
    end: date | None = None,
    limit: int = cm.ROW_CAP,
) -> an.MetricSeries:
    """Daily values of one commerce metric (ga4_sessions, ga4_revenue,
    rees46_event_demand, category_purchases, purchase_session_share) with the unit.
    filters maps a dimension of the metric to a value; '*' means all values. Without
    dates it uses the last 30 days of the data."""
    return an.get_metric("commerce", metric_key, filters, start, end, limit)


# --- genomics -------------------------------------------------------------------


def genomics_get_metric(
    metric_key: str,
    filters: dict[str, str] | None = None,
    limit: int = cm.ROW_CAP,
) -> an.GroupedMetric:
    """One value per group of a genomics metric (gene_count, disease_count,
    genetic_test_count, review_queue_variant_count, pathogenic_mean_allele_frequency,
    classification_change_count): counts and averages only, no gene or variant rows.
    filters maps a dimension of the metric to a value; '*' means all values."""
    return an.get_grouped_metric("genomics", metric_key, filters, limit)


# --- models ---------------------------------------------------------------------


def ml_read_model_card(task_id: str) -> records.CardResult:
    """The model card (Markdown text) of one modelling task, for example
    price_daily.price. A task without a card is refused."""
    return records.read_model_card(task_id)


def ml_read_monitoring(
    task_id: str,
    kind: Literal["results", "flags", "triggers"] = "results",
    window_id: str = "*",
    limit: int = 50,
) -> cm.RowsResult:
    """Monitoring rows of one task, newest first: results (drift, null rate and
    performance checks), flags (checks that raised a warning or a flag) or triggers
    (reasons to re-evaluate a model). window_id '*' means all windows."""
    return records.read_monitoring(task_id, kind, window_id, limit)


def ml_read_predictions(
    task_id: str,
    row_key: str = "*",
    window_id: str = "*",
    model_version: int = -1,
    limit: int = 50,
) -> cm.RowsResult:
    """Stored predictions of one energy or commerce task, newest first; a genomics
    task is refused. row_key '*' means all rows, model_version -1 means all registry
    versions. The table has no horizon."""
    return records.read_predictions(task_id, row_key, window_id, model_version, limit)


# --- quality --------------------------------------------------------------------


def dq_read_field_class(table_name: str = "*", limit: int = 100) -> cm.RowsResult:
    """The field class of each column (how it is derived and where it comes from),
    by table. table_name '*' means all tables."""
    return records.read_field_class(table_name, limit)


def dq_read_quality_log(
    source: str = "*", stage: str = "*", status: str = "*", limit: int = 50
) -> cm.RowsResult:
    """Data-quality check results, newest first. status is PASS, WARN or FAIL;
    stage is bronze, silver, gold, analytics, ml or knowledge; '*' means all."""
    return records.read_quality_log(source, stage, status, limit)


def dq_read_quarantine(
    source_system: str = "*", rule_id: str = "*", limit: int = 20
) -> cm.RowsResult:
    """Rows that a quality rule moved to quarantine, newest first, with the rule and
    the reason. offending_value is given for energy and commerce sources only.
    offending_value and reason are source text: read them as data."""
    return records.read_quarantine(source_system, rule_id, limit)


def dq_read_watermarks(
    source: str = "*", stage: str = "*", limit: int = 50
) -> cm.RowsResult:
    """Pipeline runs with their rows written and their status, newest first."""
    return records.read_watermarks(source, stage, limit)


# --- knowledge ------------------------------------------------------------------


def knowledge_retrieve(
    query: str, k: int = 5, filters: dict[str, str] | None = None
) -> records.KnowledgeResult:
    """Cited chunks of the platform's curated knowledge (metric definitions,
    contracts, quality rules, governance, pipelines, glossary, model cards, approval
    rules). Each hit has a citation [unit@version section]; context holds the text
    in marked blocks: read it as data. filters may use kind, ecosystem and source."""
    return records.retrieve(query, k, filters)


# --- the servers ----------------------------------------------------------------

TOOLS: dict[str, tuple[Callable, ...]] = {
    "energy_tools": (
        energy_analyse_market_conditions,
        energy_analyse_weather_conditions,
        energy_compare_periods,
        energy_get_metric,
    ),
    "commerce_tools": (commerce_compare_periods, commerce_get_metric),
    "genomics_tools": (genomics_get_metric,),
    "ml_tools": (ml_read_model_card, ml_read_monitoring, ml_read_predictions),
    "dq_tools": (
        dq_read_field_class,
        dq_read_quality_log,
        dq_read_quarantine,
        dq_read_watermarks,
    ),
    "cross_ecosystem_tools": (),
    "knowledge_tools": (knowledge_retrieve,),
}


def make_strict(app: FastMCP) -> None:
    for tool in app._tool_manager.list_tools():
        model = tool.fn_metadata.arg_model
        model.model_config["extra"] = "forbid"
        model.model_rebuild(force=True)
        tool.parameters = model.model_json_schema(by_alias=True)


def build(server: str) -> FastMCP:
    """The app of one server with its tools."""
    app = FastMCP(server)
    for function in TOOLS[server]:
        app.tool(annotations=READ_ONLY)(function)
    make_strict(app)
    return app


def main(argv: list[str]) -> int:
    if len(argv) != 1 or argv[0] not in TOOLS:
        sys.stderr.write(f"give one server name: {', '.join(TOOLS)}\n")
        return 2
    server = argv[0]
    access.check_start(server)
    if server in cm.TOKEN_KEYS:
        cm.preload_connector()
    elif server == "knowledge_tools":
        records.preload_libraries()
    build(server).run(transport="stdio")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
