"""Tool servers: scopes, bindings, grants, contracts and the guards of the tools.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: December 2026

No test connects to Databricks: the tools that query get a warehouse that returns
fixed rows.
"""

from __future__ import annotations

import re
from dataclasses import replace
from datetime import date
from pathlib import Path

import pytest
import yaml

from ai.mcp_servers import access, check, contracts, server
from ai.tools import analytics as an
from ai.tools import common as cm
from ai.tools import records

pytestmark = [pytest.mark.unit, pytest.mark.ai]

ROOT = Path(__file__).resolve().parents[1]
RULES = ROOT / "src" / "schemas" / "mappings" / "analytics_rules.yml"


class FakeWarehouse:
    """The given rows for every query; the trust query of the quality log gets the
    trust rows (none: the trust is unknown)."""

    def __init__(self, rows, trust_rows=()):
        self.rows = rows
        self.trust_rows = trust_rows

    def run(self, scope, template, params=None, *, row_cap=cm.ROW_CAP):
        scope.register(template)
        assert set(params or {}) == set(template.params)
        rows = self.trust_rows if template.sql == an.TRUST_SQL else self.rows
        return cm.QueryResult([dict(r) for r in rows], False, 1)


@pytest.fixture
def warehouse():
    def use(rows, trust_rows=()):
        cm.set_warehouse(FakeWarehouse(rows, trust_rows))

    yield use
    cm.set_warehouse(None)


def test_only_the_metric_table_of_the_shared_schema_is_allowed(tmp_path):
    scopes = cm.load_scopes()
    for name in ("energy_tools", "commerce_tools", "genomics_tools"):
        assert scopes[name].allows("shared_conformed", "metric_definition")
        assert not scopes[name].allows("shared_conformed", "dim_date")
    data = yaml.safe_load(cm.SERVERS_FILE.read_text(encoding="utf-8"))
    data["servers"]["energy_tools"]["extra_tables"] = ["shared_conformed.dim_date"]
    changed = tmp_path / "servers.yml"
    changed.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    with pytest.raises(cm.ScopeError):
        cm.load_scopes(changed)


def test_metric_bindings_equal_the_metric_definitions():
    rows = yaml.safe_load(RULES.read_text(encoding="utf-8"))["metrics"]
    defined = {(r["ecosystem"], r["metric_key"]): r["source_mart"] for r in rows}
    bound = {
        (ecosystem, key): metric.table
        for ecosystem, items in an.BINDINGS.items()
        for key, metric in items.items()
    }
    assert bound == defined


def test_every_binding_has_its_fixed_queries():
    for domain in an.DOMAINS.values():
        for key, metric in domain.metrics.items():
            if metric.dated:
                assert key in domain.series_templates
                assert key in domain.period_templates
            else:
                assert key in domain.group_templates


def test_genomics_metrics_group_by_no_gene_or_variant():
    for metric in an.BINDINGS["genomics"].values():
        assert not metric.dated
        assert not [d for d in metric.dimensions if d.endswith(("_key", "_symbol"))]


def test_total_means_the_total_channel_of_a_subsystem():
    sql = an.series_sql(an.BINDINGS["energy"]["site_energy_consumption"])
    assert "CONCAT(m.subsystem, '_total')" in sql


def test_grouped_metric_returns_one_value_per_group(warehouse):
    warehouse([{"population_group": "afr", "value": 0.25}])
    result = an.get_grouped_metric("genomics", "pathogenic_mean_allele_frequency")
    assert result.data[0].dimensions == {"population_group": "afr"}
    assert result.data[0].value == 0.25


class ParamsWarehouse(FakeWarehouse):
    """The fake warehouse that keeps the parameters of its last metric query."""

    def run(self, scope, template, params=None, *, row_cap=cm.ROW_CAP):
        # the trust query and the query of a note keep no parameters
        if template.sql != an.TRUST_SQL and " values of " not in template.name:
            self.params = dict(params or {})
        return super().run(scope, template, params, row_cap=row_cap)


def test_group_by_groups_only_by_the_given_dimensions():
    sql = an.group_sql(an.BINDINGS["genomics"]["gene_count"])
    assert "CASE WHEN :g_primary_gene_category = 'yes'" in sql
    assert "CASE WHEN :g_is_pharmacogene = 'yes'" in sql
    fake = ParamsWarehouse([{"primary_gene_category": "drug_target", "value": 12}])
    cm.set_warehouse(fake)
    try:
        result = an.DOMAINS["genomics"].groups(
            "gene_count", {"primary_gene_category": "*"}, 50, ["primary_gene_category"]
        )
        assert fake.params["g_primary_gene_category"] == "yes"
        assert fake.params["g_is_pharmacogene"] == "no"
        assert result.data[0].dimensions == {"primary_gene_category": "drug_target"}
        both = {"primary_gene_category": "drug_target", "is_pharmacogene": "true"}
        fake.rows = [{**both, "value": 5}]
        result = an.DOMAINS["genomics"].groups("gene_count", None, 50)
        assert fake.params["g_is_pharmacogene"] == "yes"
        assert set(result.data[0].dimensions) == {
            "primary_gene_category",
            "is_pharmacogene",
        }
    finally:
        cm.set_warehouse(None)


def test_group_by_must_name_dimensions_of_the_metric():
    with pytest.raises(cm.ToolFailure, match="must name dimensions"):
        an.DOMAINS["genomics"].groups("gene_count", None, 50, ["gene_key"])


@pytest.fixture
def price_domain(monkeypatch):
    """The energy tools with known date bounds of the price mart."""
    domain = an.DOMAINS["energy"]
    mart = domain.metrics["average_market_price"].mart
    monkeypatch.setitem(domain._bounds, mart, (date(2026, 9, 1), date(2026, 11, 12)))
    yield domain
    cm.set_warehouse(None)


def test_an_empty_group_by_gives_one_daily_value(price_domain):
    sql = an.series_sql(price_domain.metrics["average_market_price"])
    assert "GROUP BY 1, 2 ORDER BY 1, 2" in sql and "AVG(" in sql
    day = date(2026, 11, 12)
    fake = ParamsWarehouse(
        [{"local_date": day, "market_area_code": "*", "value": 230.5}]
    )
    cm.set_warehouse(fake)
    result = price_domain.series("average_market_price", None, None, None, 50, [])
    assert fake.params["g_market_area_code"] == "no"
    assert result.data[0].dimensions == {} and result.data[0].value == 230.5
    price_domain.series("average_market_price", None, None, None, 50)
    assert fake.params["g_market_area_code"] == "yes"


def test_compare_gives_both_periods_and_the_change_of_each_group(price_domain):
    assert "GROUP BY 2" in an.period_sql(price_domain.metrics["average_market_price"])
    rows = [
        {"period": "a", "market_area_code": "at", "value": 100.0, "days": 30},
        {"period": "b", "market_area_code": "at", "value": 110.0, "days": 30},
        {"period": "b", "market_area_code": "be", "value": 50.0, "days": 30},
    ]
    fake = ParamsWarehouse(rows)
    cm.set_warehouse(fake)
    none = (None, None)
    result = price_domain.compare(
        "average_market_price",
        {"market_area_code": "*"},
        none,
        none,
        ["market_area_code"],
    )
    assert fake.params["g_market_area_code"] == "yes"
    assert [(p.dimensions["market_area_code"], p.period) for p in result.data] == [
        ("at", "a"),
        ("at", "b"),
        ("be", "a"),
        ("be", "b"),
    ]
    assert result.change is None
    at, be = result.changes
    assert at.change == 10.0 and at.relative_change == 0.1
    assert be.change is None and result.data[2].days == 0
    fake.rows = [
        {"period": "a", "market_area_code": "*", "value": 100.0, "days": 30},
        {"period": "b", "market_area_code": "*", "value": 120.0, "days": 30},
    ]
    whole = price_domain.compare("average_market_price", None, none, none)
    assert fake.params["g_market_area_code"] == "no"
    assert whole.change == 20.0 and whole.changes == []
    assert whole.data[0].dimensions == {}


def test_price_and_generation_are_of_de_lu_unless_asked_otherwise():
    metrics = an.BINDINGS["energy"]
    for key in (
        "generation_by_carrier",
        "average_market_price",
        "price_volatility",
        "negative_price_intervals",
        "renewable_share",
    ):
        assert metrics[key].default_filters == {"market_area_code": "de_lu"}
    params, warnings = an.DOMAINS["energy"].filter_params(
        metrics["average_market_price"], None
    )
    assert params == {"f_market_area_code": "de_lu"} and "de_lu" in warnings[0]


def test_incomplete_last_days_are_left_out(monkeypatch):
    domain = an.DOMAINS["energy"]
    metric = domain.metrics["renewable_share"]
    bounds = (date(2026, 9, 1), date(2026, 11, 12))
    monkeypatch.setitem(domain._bounds, metric.mart, bounds)
    monkeypatch.setattr(domain, "_complete", {})
    sql = an.complete_sql(metric.complete_by)
    assert "m.market_area_code = 'de_lu'" in sql and "0.95 * fullest" in sql

    class Complete(ParamsWarehouse):
        def run(self, scope, template, params=None, *, row_cap=cm.ROW_CAP):
            if template.name.endswith(" complete"):
                return cm.QueryResult([{"last_date": date(2026, 11, 9)}], False, 1)
            return super().run(scope, template, params, row_cap=row_cap)

    fake = Complete([])
    cm.set_warehouse(fake)
    try:
        result = domain.series("renewable_share", None, None, None, 50, [])
        assert fake.params["range_end"] == date(2026, 11, 9)
        assert result.as_of == "2026-11-09"
        assert any("incomplete" in text for text in result.warnings)
        end = date(2026, 11, 12)
        domain.compare(
            "renewable_share",
            None,
            (date(2026, 10, 1), date(2026, 10, 31)),
            (date(2026, 11, 1), end),
        )
        assert fake.params["b_end"] == date(2026, 11, 9)
    finally:
        cm.set_warehouse(None)


def test_a_comparison_by_group_may_hold_more_rows(price_domain):
    caps = []

    class Caps(FakeWarehouse):
        def run(self, scope, template, params=None, *, row_cap=cm.ROW_CAP):
            # the trust query and the query of a note have their own caps
            if template.sql != an.TRUST_SQL and " values of " not in template.name:
                caps.append(row_cap)
            return super().run(scope, template, params, row_cap=row_cap)

    cm.set_warehouse(Caps([]))
    none = (None, None)
    price_domain.compare("average_market_price", None, none, none)
    group = ["market_area_code"]
    price_domain.compare("average_market_price", None, none, none, group)
    assert caps == [cm.ROW_CAP, cm.ROW_CAP_MAX]


def test_a_cut_result_is_called_no_total():
    assert "not a total or a count" in cm.cut_note(20)


def test_a_filter_value_with_other_characters_is_refused():
    with pytest.raises(cm.ToolFailure):
        cm.check_text("location_key", "x'; DROP")


def test_grants_follow_servers_yml():
    assert access.is_allowed("genomics_specialist", "genomics_tools")
    assert not access.is_allowed("genomics_specialist", "energy_tools")
    with pytest.raises(access.GrantDenied):
        access.require("energy_specialist", "genomics_tools")


def test_a_server_gets_its_own_token_only():
    values = {
        "DATABRICKS_HOST": "host",
        "DATABRICKS_HTTP_PATH": "path",
        "ECRMAP_TOOLS_GENOMICS_TOKEN": "one",
        "ECRMAP_TOOLS_ENERGY_TOKEN": "two",
    }
    env = access.spawn_env("genomics_specialist", "genomics_tools", values)
    assert env["ECRMAP_TOOLS_GENOMICS_TOKEN"] == "one"
    assert "ECRMAP_TOOLS_ENERGY_TOKEN" not in env


def test_the_token_keys_come_from_the_servers_that_read_databricks():
    assert cm.TOKEN_KEYS == {
        "energy_tools": "ECRMAP_TOOLS_ENERGY_TOKEN",
        "commerce_tools": "ECRMAP_TOOLS_COMMERCE_TOKEN",
        "genomics_tools": "ECRMAP_TOOLS_GENOMICS_TOKEN",
        "ml_tools": "ECRMAP_TOOLS_ML_TOKEN",
        "dq_tools": "ECRMAP_TOOLS_DQ_TOKEN",
    }
    assert records.OPEN_ECOSYSTEMS == ("energy", "commerce")


def test_each_ecosystem_gets_its_standard_tools_from_its_metrics():
    for ecosystem, domain in an.DOMAINS.items():
        made = {f.__name__: f for f, _args in server.MADE[domain.scope.server]}
        dated = [k for k, m in domain.metrics.items() if m.dated]
        grouped = [k for k, m in domain.metrics.items() if not m.dated]
        if dated:
            assert ", ".join(dated) in made[f"{ecosystem}_get_metric"].__doc__
            assert f"{ecosystem}_compare_periods" in made
        else:
            assert ", ".join(grouped) in made[f"{ecosystem}_get_metric"].__doc__
    genomics = server.MADE["genomics_tools"][0][0].__doc__
    assert "no gene or variant rows" in genomics


def test_a_new_ecosystem_needs_no_code(monkeypatch):
    """The commerce metrics under a new ecosystem name get their tools and a token key
    from the configuration alone."""
    scope = replace(cm.load_scopes()["commerce_tools"], server="retail_tools")
    monkeypatch.setitem(an.DOMAINS, "retail", an.Domain("commerce", scope, an.BINDINGS))
    made = server.metric_tools("retail")
    assert [f.__name__ for f, _args in made] == [
        "retail_compare_periods",
        "retail_get_metric",
    ]
    assert made[1][0].__doc__.startswith("Daily values of one retail metric (ga4_")
    assert cm.token_keys({"retail_tools": scope}) == {
        "retail_tools": "ECRMAP_TOOLS_RETAIL_TOKEN"
    }


def test_the_built_tools_are_the_listed_tools():
    scopes = cm.load_scopes()
    assert set(server.TOOLS) == set(scopes)
    for name, scope in scopes.items():
        assert tuple(f.__name__ for f in server.TOOLS[name]) == scope.tools


def test_the_contracts_have_no_error():
    """A lock that is behind the code is pending, which the command writes."""
    assert contracts.analyse_repository().errors == []


def test_the_lock_is_not_written_without_yes(tmp_path, monkeypatch):
    lock = tmp_path / "tools.lock.json"
    monkeypatch.setattr(contracts, "LOCK_FILE", lock)
    monkeypatch.setattr(
        contracts,
        "analyse_repository",
        lambda: contracts.Analysis(pending=["new tool"], lock={"tools": {}}),
    )
    assert contracts.main(lambda _prompt: "n") == 1
    assert not lock.exists()


def test_the_predictions_of_a_genomics_task_are_refused():
    genomics = [
        task
        for task, path in records.card_paths().items()
        if path.parent.name == "genomics"
    ]
    if not genomics:
        pytest.skip("no genomics model card")
    with pytest.raises(cm.ToolFailure):
        records.read_predictions(genomics[0])


def test_quarantine_values_show_for_energy_and_commerce_only(warehouse):
    warehouse(
        [
            {"source_system": "smard", "offending_value": "12", "reason": "r"},
            {"source_system": "clinvar", "offending_value": "x", "reason": "r"},
        ]
    )
    result = records.read_quarantine()
    assert result.data[0]["offending_value"] == "12"
    assert result.data[1]["offending_value"] is None
    assert any("hidden" in text for text in result.warnings)


def test_the_boundary_lists_agree_with_the_scopes():
    scopes = cm.load_scopes()
    assert set(check.CHECKS) == set(cm.TOKEN_KEYS)
    for name, tables in check.CHECKS.items():
        assert all(scopes[name].allows(*table) for table in tables["allowed"])
        assert not any(scopes[name].allows(*table) for table in tables["refused"])


def test_every_server_with_a_tool_is_called_by_the_check():
    for name, scope in cm.load_scopes().items():
        called = {tool for tool, _args in check.DEFAULT_CALLS[name]}
        assert called == set(scope.tools)


# --- bad input ------------------------------------------------------------------

PRICE_KEY = "average_market_price"
NONE = (None, None)


@pytest.mark.parametrize(
    "call",
    [
        lambda d: d.series("no_such_metric", None, None, None, 50),
        lambda d: d.series("gene_count", None, None, None, 50),
        lambda d: d.series(PRICE_KEY, {"colour": "red"}, None, None, 50),
        lambda d: d.series(PRICE_KEY, {"market_area_code": "x'--"}, None, None, 50),
        lambda d: d.series(PRICE_KEY, None, None, None, 0),
        lambda d: d.series(PRICE_KEY, None, None, None, -1),
        lambda d: d.series(PRICE_KEY, None, None, None, 10**9),
        lambda d: d.series(PRICE_KEY, None, None, None, 50, ["gene_key"]),
        lambda d: d.series(PRICE_KEY, None, date(2026, 10, 1), None, 50),
        lambda d: d.series(PRICE_KEY, None, date(2026, 11, 2), date(2026, 11, 1), 50),
        lambda d: d.series(PRICE_KEY, None, date(1990, 1, 1), date(1990, 1, 31), 50),
        lambda d: d.series(PRICE_KEY, None, date(2030, 1, 1), date(2030, 1, 31), 50),
        lambda d: d.compare(PRICE_KEY, None, (date(2026, 10, 1), None), NONE),
        lambda d: d.compare(
            PRICE_KEY,
            None,
            (date(2026, 10, 9), date(2026, 10, 1)),
            (date(2026, 11, 1), date(2026, 11, 2)),
        ),
    ],
)
def test_bad_input_is_a_tool_failure_not_a_crash(price_domain, warehouse, call):
    warehouse([])
    with pytest.raises(cm.ToolFailure):
        call(price_domain)


def test_a_query_without_rows_gives_an_empty_result(price_domain, warehouse):
    warehouse([])
    group = ["market_area_code"]
    assert price_domain.series(PRICE_KEY, None, None, None, 50, []).data == []
    assert price_domain.compare(PRICE_KEY, None, NONE, NONE, group).data == []
    assert len(price_domain.compare(PRICE_KEY, None, NONE, NONE).data) == 2
    assert an.DOMAINS["genomics"].groups("gene_count", None, 50, []).data == []


def test_no_tool_can_change_data():
    for domain in an.DOMAINS.values():
        templates = [
            *domain.series_templates.values(),
            *domain.period_templates.values(),
            *domain.group_templates.values(),
            *domain.bounds_templates.values(),
            *domain.complete_templates.values(),
        ]
        assert all(t.sql.lstrip().startswith(("SELECT", "WITH")) for t in templates)
    changes = re.compile(
        r"\b(?:DELETE FROM|DROP (?:TABLE|VIEW|SCHEMA)|TRUNCATE TABLE|INSERT INTO"
        r"|MERGE INTO|UPDATE \w+ SET|ALTER TABLE|CREATE (?:OR REPLACE )?TABLE|GRANT )"
    )
    for folder in ("tools", "mcp_servers"):
        for path in (ROOT / "ai" / folder).glob("*.py"):
            assert not changes.search(path.read_text(encoding="utf-8")), path.name


def test_last_days_reads_the_last_days_of_the_data(price_domain):
    day = date(2026, 11, 12)
    fake = ParamsWarehouse([{"local_date": day, "market_area_code": "*", "value": 1.0}])
    cm.set_warehouse(fake)
    price_domain.series("average_market_price", None, None, None, 50, [], 1)
    assert fake.params["range_start"] == day and fake.params["range_end"] == day
    rows = [
        {"period": "a", "market_area_code": "*", "value": 1.0, "days": 7},
        {"period": "b", "market_area_code": "*", "value": 2.0, "days": 7},
    ]
    fake.rows = rows
    none = (None, None)
    price_domain.compare("average_market_price", None, none, none, None, 7)
    assert fake.params["b_start"] == date(2026, 11, 6)
    assert fake.params["a_end"] == date(2026, 11, 5)
    assert fake.params["a_start"] == date(2026, 10, 30)


def test_last_days_cannot_join_dates_and_must_be_in_range(price_domain):
    day = date(2026, 11, 1)
    with pytest.raises(cm.ToolFailure, match="not both"):
        price_domain.series("average_market_price", None, day, day, 50, [], 3)
    with pytest.raises(cm.ToolFailure, match="last_days is outside"):
        price_domain.series("average_market_price", None, None, None, 50, [], 0)


def test_a_filter_without_rows_lists_the_values_the_dimension_holds(
    price_domain, monkeypatch
):
    monkeypatch.setattr(price_domain, "_values", {})

    class Empty(FakeWarehouse):
        def run(self, scope, template, params=None, *, row_cap=cm.ROW_CAP):
            scope.register(template)
            if template.name.endswith(" values of market_area_code"):
                rows = [{"value": "de_lu"}, {"value": "at"}]
                return cm.QueryResult(rows, False, 1)
            return cm.QueryResult([], False, 1)

    cm.set_warehouse(Empty([]))
    result = price_domain.series("average_market_price", None, None, None, 50, [])
    assert result.row_count == 0
    note = "no rows for this filter and range; market_area_code holds: de_lu, at"
    assert note in result.warnings


def test_a_filter_value_with_a_bang_leaves_the_listed_values_out():
    metric = an.BINDINGS["energy"]["generation_by_carrier"]
    sql = an.series_sql(metric)
    assert "SUBSTRING(:f_carrier_key, 1, 1) = '!'" in sql
    assert "array_contains(split(SUBSTRING(:f_carrier_key, 2), '[|]')" in sql
    domain = an.DOMAINS["energy"]
    left_out = {"carrier_key": "!wind_onshore|wind_offshore"}
    params, _ = domain.filter_params(metric, left_out)
    assert params["f_carrier_key"] == "!wind_onshore|wind_offshore"
    with pytest.raises(cm.ToolFailure, match="characters that are not allowed"):
        domain.filter_params(metric, {"carrier_key": "!wind;drop"})
