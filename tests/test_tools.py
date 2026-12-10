"""Tool servers: scopes, bindings, grants, contracts and the guards of the tools.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: December 2026

No test connects to Databricks: the tools that query get a warehouse that returns
fixed rows.
"""

from __future__ import annotations

from dataclasses import replace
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
