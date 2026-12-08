"""Mart tools: metrics, comparisons, the energy analyses and the trust annotation.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: October 2026

`metrics.yml` binds each metric to a mart. For each metric this module builds the
fixed SQL and registers it with the scope of its server at import: a daily series and
a comparison of two periods for a mart with dates, a grouped value for a mart without
dates (genomics, which returns counts and averages only). A caller filters on the
dimensions of the metric; '*' means all values. The first query on a dated mart reads
its date range, which is kept for the life of the process; a call without dates uses
the last 30 days of the mart.

Both energy analyses are descriptive: they state what the data shows and make no
claim about a cause. Every result carries the trust of its source: the newest row per
component and check of the quality log in the stages analytics and gold; the worst
status wins (fail over warn over pass), no rows give unknown, and a lookup that fails
gives unknown and a warning. Library only.
"""

from __future__ import annotations

import re
import sys
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict

from ai.tools import common as cm

METRICS_FILE = Path(__file__).with_name("metrics.yml")
DATED_PERIODS = ("sum", "mean", "weighted_mean")
GROUPED_PERIODS = ("sum", "mean", "count", "distinct_count")
TAKE = ("largest", "finest")
ANY = "*"
NOT_SET = "not set"
_IDENT = re.compile(r"^[a-z][a-z0-9_]*$")


# --- trust ----------------------------------------------------------------------

FAIL = frozenset({"FAIL", "ERROR"})
PASS = frozenset({"PASS"})
ORDER = {"pass": 0, "unknown": 1, "warn": 2, "fail": 3}
TRUST_SQL = (
    "SELECT component, metric_name, status, recorded_at FROM ("
    "SELECT component, metric_name, status, recorded_at, ROW_NUMBER() OVER ("
    "PARTITION BY component, metric_name ORDER BY recorded_at DESC) AS rn "
    "FROM [[quality.quality_audit_log]] "
    "WHERE source = :source AND stage IN ('analytics', 'gold')) WHERE rn = 1"
)


def level(status: object) -> str:
    """pass, warn or fail for one status text. A status that is not known counts as
    warn, because a result nobody can read must not look clean."""
    text = str(status).upper()
    if text in FAIL:
        return "fail"
    return "pass" if text in PASS else "warn"


def _stamp(value: Any) -> str | None:
    if value is None:
        return None
    return value.isoformat() if isinstance(value, (date, datetime)) else str(value)


def trust_from_rows(rows: Iterable[Mapping[str, Any]]) -> cm.Trust:
    """The trust of the newest check rows of one source."""
    found = [(level(r["status"]), r) for r in rows]
    if not found:
        return cm.Trust(status="unknown")
    worst = max((lv for lv, _ in found), key=ORDER.__getitem__)
    names = sorted(
        {f"{r['component']}.{r['metric_name']}" for lv, r in found if lv == worst}
    )
    stamps = [s for s in (_stamp(r.get("recorded_at")) for _, r in found) if s]
    return cm.Trust(
        status=worst,
        failed_checks=[] if worst == "pass" else names[:5],
        checked_at=max(stamps) if stamps else None,
    )


class TrustLookup:
    """The trust of a source, read through the scope of one server and kept."""

    def __init__(self, scope: cm.ServerScope) -> None:
        self._scope = scope
        self._template = scope.register(
            cm.SqlTemplate("trust lookup", TRUST_SQL, ("source",))
        )
        self._kept: dict[str, cm.Trust] = {}

    def get(self, source: str) -> tuple[cm.Trust, list[str]]:
        """(trust, warnings) for one source."""
        if source in self._kept:
            return self._kept[source], []
        try:
            result = cm.get_warehouse().run(
                self._scope, self._template, {"source": source}
            )
        except Exception as exc:
            detail = cm.redact(f"{type(exc).__name__}: {exc}")
            sys.stderr.write(f"trust lookup for {source} failed: {detail}\n")
            return cm.Trust(status="unknown"), [
                f"trust of {source} could not be read; it is shown as unknown"
            ]
        trust = trust_from_rows(result.rows)
        self._kept[source] = trust
        notes = []
        if trust.status == "unknown":
            notes.append(f"the quality log has no analytics or gold rows for {source}")
        return trust, notes


# --- bindings -------------------------------------------------------------------


@dataclass(frozen=True)
class Resolution:
    column: str
    take: str
    one_row_per: tuple[str, ...]
    count_column: str | None = None


@dataclass(frozen=True)
class Metric:
    key: str
    ecosystem: str
    schema: str
    table: str
    values: tuple[str, ...]
    unit: str
    period: str
    dimensions: tuple[str, ...]
    trust_source: str
    dated: bool = True
    weight: str | None = None
    resolution: Resolution | None = None
    note: str | None = None
    default_filters: dict[str, str] = field(default_factory=dict)
    total_of: dict[str, str] = field(default_factory=dict)

    @property
    def mart(self) -> str:
        return f"{self.schema}.{self.table}"


def _metric(ecosystem: str, key: str, item: dict) -> Metric:
    schema, _, table = item["mart"].partition(".")
    value = item["value"]
    values = tuple(value) if isinstance(value, list) else (value,)
    raw = item.get("resolution")
    resolution = None
    if raw:
        resolution = Resolution(
            column=raw["column"],
            take=raw["take"],
            one_row_per=tuple(raw["one_row_per"]),
            count_column=raw.get("count_column"),
        )
        if resolution.take not in TAKE:
            raise cm.ScopeError(f"{key}: take {resolution.take} is not known")
        if resolution.take == "finest" and not resolution.count_column:
            raise cm.ScopeError(f"{key}: take finest needs a count_column")
    dated = item.get("dated", True)
    total_of = item.get("total_of", {})
    names = [table, *values, *item["dimensions"], item.get("weight") or "x"]
    names += [*total_of, *total_of.values()]
    if resolution:
        names += [resolution.column, resolution.count_column or "x"]
        names += resolution.one_row_per
    if schema != f"{ecosystem}_analytics" or not table:
        raise cm.ScopeError(f"{key}: mart {item['mart']} is not an {ecosystem} mart")
    if not _IDENT.match(key) or not all(_IDENT.match(n) for n in names):
        raise cm.ScopeError(f"{key}: a name is not a plain identifier")
    if item["period"] not in (DATED_PERIODS if dated else GROUPED_PERIODS):
        raise cm.ScopeError(f"{key}: period {item['period']} is not known")
    if item["period"] == "weighted_mean" and not item.get("weight"):
        raise cm.ScopeError(f"{key}: a weighted mean needs a weight column")
    defaults = item.get("default_filters", {})
    if (set(defaults) | set(total_of)) - set(item["dimensions"]):
        raise cm.ScopeError(f"{key}: a filter rule is not on a dimension")
    return Metric(
        key=key,
        ecosystem=ecosystem,
        schema=schema,
        table=table,
        values=values,
        unit=item["unit"],
        period=item["period"],
        dimensions=tuple(item["dimensions"]),
        trust_source=item["trust_source"],
        dated=dated,
        weight=item.get("weight"),
        resolution=resolution,
        note=item.get("note"),
        default_filters=dict(defaults),
        total_of=dict(total_of),
    )


def load_metrics(path: Path = METRICS_FILE) -> dict[str, dict[str, Metric]]:
    """Ecosystem -> metric key -> binding; a malformed binding raises ScopeError."""
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    return {
        ecosystem: {key: _metric(ecosystem, key, item) for key, item in items.items()}
        for ecosystem, items in data.items()
    }


# --- fixed SQL ------------------------------------------------------------------


def _value(metric: Metric) -> str:
    parts = [f"m.{name}" for name in metric.values]
    return parts[0] if len(parts) == 1 else f"({' + '.join(parts)})"


def _source(metric: Metric) -> str:
    """The mart, or one row per key of it at the resolution of the metric."""
    table = f"[[{metric.mart}]]"
    rule = metric.resolution
    if rule is None:
        return f"{table} m"
    if rule.take == "largest":
        keep, order = f"t.{metric.values[0]} IS NOT NULL", "DESC"
    else:
        keep, order = f"t.{rule.count_column} > 1", "ASC"
    keys = ", ".join(rule.one_row_per)
    return (
        "(SELECT * FROM (SELECT t.*, ROW_NUMBER() OVER ("
        f"PARTITION BY {keys} ORDER BY t.{rule.column} {order}) AS rn "
        f"FROM {table} t WHERE {keep}) WHERE rn = 1) m"
    )


def _filters(metric: Metric) -> str:
    clauses = []
    for dim in metric.dimensions:
        column = f"m.{dim}"
        if not metric.dated:
            column = f"COALESCE(CAST(m.{dim} AS STRING), '{NOT_SET}')"
        match = f"{column} = :f_{dim}"
        if dim in metric.total_of:
            whole = f"CONCAT(m.{metric.total_of[dim]}, '_total')"
            match += f" OR (:f_{dim} = 'total' AND {column} = {whole})"
        clauses.append(f"(:f_{dim} = '*' OR {match})")
    return " AND ".join(clauses)


def _and_filters(metric: Metric) -> str:
    return f" AND {_filters(metric)}" if metric.dimensions else ""


def _aggregate(metric: Metric) -> str:
    value = _value(metric)
    if metric.period == "sum":
        return f"SUM({value})"
    if metric.period == "mean":
        return f"AVG({value})"
    if metric.period == "count":
        return "COUNT(*)"
    if metric.period == "distinct_count":
        return f"COUNT(DISTINCT {value})"
    weight = f"m.{metric.weight}"
    return f"SUM({value} * {weight}) / NULLIF(SUM({weight}), 0)"


def series_sql(metric: Metric) -> str:
    dims = "".join(f", m.{d} AS {d}" for d in metric.dimensions)
    order = ", ".join(["m.local_date", *(f"m.{d}" for d in metric.dimensions)])
    return (
        f"SELECT m.local_date AS local_date{dims}, {_value(metric)} AS value "
        f"FROM {_source(metric)} "
        "WHERE m.local_date BETWEEN :range_start AND :range_end"
        f"{_and_filters(metric)} ORDER BY {order}"
    )


def period_sql(metric: Metric) -> str:
    def one(tag: str) -> str:
        return (
            f"SELECT '{tag}' AS period, {_aggregate(metric)} AS value, "
            "COUNT(DISTINCT m.local_date) AS days "
            f"FROM {_source(metric)} "
            f"WHERE m.local_date BETWEEN :{tag}_start AND :{tag}_end"
            f"{_and_filters(metric)}"
        )

    return f"{one('a')} UNION ALL {one('b')}"


def group_sql(metric: Metric) -> str:
    dims = ", ".join(
        f"COALESCE(CAST(m.{d} AS STRING), '{NOT_SET}') AS {d}"
        for d in metric.dimensions
    )
    positions = ", ".join(str(i + 1) for i in range(len(metric.dimensions)))
    return (
        f"SELECT {dims}, {_aggregate(metric)} AS value FROM {_source(metric)} "
        f"WHERE {_filters(metric)} GROUP BY {positions} ORDER BY value DESC"
    )


def bounds_sql(mart: str) -> str:
    return (
        "SELECT MIN(m.local_date) AS first_date, MAX(m.local_date) AS last_date "
        f"FROM [[{mart}]] m"
    )


def filter_names(metric: Metric) -> tuple[str, ...]:
    return tuple(f"f_{d}" for d in metric.dimensions)


# --- results --------------------------------------------------------------------


class MetricPoint(BaseModel):
    model_config = ConfigDict(extra="forbid")

    local_date: date
    dimensions: dict[str, str | None]
    value: float | None


class MetricSeries(cm.TrustedToolResult):
    metric_key: str
    unit: str
    data: list[MetricPoint]


class PeriodValue(BaseModel):
    model_config = ConfigDict(extra="forbid")

    period: str
    start: date
    end: date
    value: float | None
    days: int


class PeriodComparison(cm.TrustedToolResult):
    metric_key: str
    unit: str
    aggregation: str
    data: list[PeriodValue]
    change: float | None = None
    relative_change: float | None = None


class GroupValue(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dimensions: dict[str, str]
    value: float | None


class GroupedMetric(cm.TrustedToolResult):
    metric_key: str
    unit: str
    aggregation: str
    data: list[GroupValue]


# --- the metric tools of one ecosystem ------------------------------------------


class Domain:
    """The metric tools of one ecosystem, on the scope of one server."""

    def __init__(
        self,
        ecosystem: str,
        scope: cm.ServerScope,
        bindings: dict[str, dict[str, Metric]],
    ) -> None:
        self.ecosystem = ecosystem
        self.scope = scope
        self.trust = TrustLookup(scope)
        self.metrics = bindings[ecosystem]
        self._other = {
            key for eco, items in bindings.items() if eco != ecosystem for key in items
        }
        self.series_templates: dict[str, cm.SqlTemplate] = {}
        self.period_templates: dict[str, cm.SqlTemplate] = {}
        self.group_templates: dict[str, cm.SqlTemplate] = {}
        for key, metric in self.metrics.items():
            filters = filter_names(metric)
            if not metric.dated:
                self.group_templates[key] = self._register(
                    f"{key} groups", group_sql(metric), filters
                )
                continue
            self.series_templates[key] = self._register(
                f"{key} series",
                series_sql(metric),
                ("range_start", "range_end", *filters),
            )
            self.period_templates[key] = self._register(
                f"{key} periods",
                period_sql(metric),
                ("a_start", "a_end", "b_start", "b_end", *filters),
            )
        self.bounds_templates = {
            mart: self._register(f"bounds {mart}", bounds_sql(mart), ())
            for mart in sorted({m.mart for m in self.metrics.values() if m.dated})
        }
        self._bounds: dict[str, tuple[date, date]] = {}
        self.definitions = self._register(
            "metric definitions",
            f"SELECT metric_key, source_mart FROM [[{cm.METRIC_TABLE}]] "
            "WHERE ecosystem = :ecosystem",
            ("ecosystem",),
        )

    def _register(self, name: str, sql: str, params: tuple[str, ...]) -> cm.SqlTemplate:
        return self.scope.register(cm.SqlTemplate(name, sql, params))

    def metric(self, key: str) -> Metric:
        if key in self.metrics:
            return self.metrics[key]
        if key in self._other:
            raise cm.ToolFailure(
                "wrong_ecosystem",
                f"{key} is not a {self.ecosystem} metric",
                f"the {self.ecosystem} metrics are {sorted(self.metrics)}",
            )
        raise cm.ToolFailure(
            "unknown_metric",
            f"{key} is not a metric",
            f"the {self.ecosystem} metrics are {sorted(self.metrics)}",
        )

    def bounds(self, mart: str) -> tuple[date, date]:
        """The first and last date of a mart, read once per process."""
        if mart not in self._bounds:
            result = cm.get_warehouse().run(self.scope, self.bounds_templates[mart])
            row = result.rows[0] if result.rows else {}
            if row.get("first_date") is None:
                raise cm.ToolFailure("range_outside_data", f"{mart} holds no rows", "")
            self._bounds[mart] = (row["first_date"], row["last_date"])
        return self._bounds[mart]

    def filter_params(
        self, metric: Metric, filters: dict[str, str] | None
    ) -> tuple[dict[str, str], list[str]]:
        given = dict(filters or {})
        unknown = set(given) - set(metric.dimensions)
        if unknown:
            raise cm.ToolFailure(
                "invalid_argument",
                f"{sorted(unknown)} are not dimensions of {metric.key}",
                f"the dimensions are {list(metric.dimensions)}",
            )
        warnings = []
        params = {}
        for dim in metric.dimensions:
            if dim in given:
                value = cm.check_text(dim, str(given[dim]))
            elif dim in metric.default_filters:
                value = metric.default_filters[dim]
                warnings.append(
                    f"{dim} is filtered to '{value}'; give {dim}='*' to see all values"
                )
            else:
                value = ANY
            params[f"f_{dim}"] = value
        return params, warnings

    def span(
        self, mart: str, start: date | None, end: date | None
    ) -> tuple[date, date, date]:
        """The dates of a call and the last date of the mart."""
        first, last = self.bounds(mart)
        if start is None and end is None:
            start, end = cm.default_range(last)
        elif start is None or end is None:
            raise cm.ToolFailure(
                "invalid_argument", "give both start and end, or neither", ""
            )
        if start > end:
            raise cm.ToolFailure("invalid_argument", "start is after end", "")
        if end < first or start > last:
            raise cm.ToolFailure(
                "range_outside_data",
                f"{mart} covers {first} to {last}",
                "choose dates inside that range",
            )
        return start, end, last

    def _check_limit(self, limit: int) -> None:
        if not 1 <= limit <= cm.ROW_CAP_MAX:
            raise cm.ToolFailure(
                "invalid_argument", f"limit is outside 1 to {cm.ROW_CAP_MAX}", ""
            )

    def _notes(self, metric: Metric, warnings: list[str]) -> list[str]:
        notes = [*warnings]
        if metric.note:
            notes.append(metric.note)
        rule = metric.resolution
        if rule:
            notes.append(
                f"where a day holds several resolutions, the {rule.take} one is used"
            )
        return notes

    def series(
        self,
        key: str,
        filters: dict[str, str] | None,
        start: date | None,
        end: date | None,
        limit: int,
    ) -> MetricSeries:
        metric = self.metric(key)
        self._check_limit(limit)
        params, warnings = self.filter_params(metric, filters)
        start, end, last = self.span(metric.mart, start, end)
        result = cm.get_warehouse().run(
            self.scope,
            self.series_templates[key],
            {"range_start": start, "range_end": end, **params},
            row_cap=limit,
        )
        points = [
            MetricPoint(
                local_date=row["local_date"],
                dimensions={d: row[d] for d in metric.dimensions},
                value=cm.number(row["value"]),
            )
            for row in result.rows
        ]
        notes = self._notes(metric, warnings)
        if result.truncated:
            notes.append(f"the result is cut at {limit} rows; narrow the filter")
        if not points:
            notes.append("no rows for this filter and range")
        trust, trust_notes = self.trust.get(metric.trust_source)
        notes += trust_notes
        return MetricSeries(
            metric_key=key,
            unit=metric.unit,
            data=points,
            source_tables=[metric.mart],
            as_of=str(last),
            row_count=len(points),
            truncated=result.truncated,
            warnings=notes,
            trust=trust,
        )

    def compare(
        self,
        key: str,
        filters: dict[str, str] | None,
        a: tuple[date | None, date | None],
        b: tuple[date | None, date | None],
    ) -> PeriodComparison:
        metric = self.metric(key)
        params, warnings = self.filter_params(metric, filters)
        _first, last = self.bounds(metric.mart)
        if all(v is None for v in (*a, *b)):
            b = cm.default_range(last)
            a_end = b[0] - timedelta(days=1)
            a = cm.default_range(a_end)
        elif any(v is None for v in (*a, *b)):
            raise cm.ToolFailure(
                "invalid_argument",
                "give all four dates of the two periods, or none",
                "",
            )
        if a[0] > a[1] or b[0] > b[1]:
            raise cm.ToolFailure(
                "invalid_argument", "a period starts after it ends", ""
            )
        result = cm.get_warehouse().run(
            self.scope,
            self.period_templates[key],
            {
                "a_start": a[0],
                "a_end": a[1],
                "b_start": b[0],
                "b_end": b[1],
                **params,
            },
        )
        by_tag = {row["period"]: row for row in result.rows}
        spans = {"a": a, "b": b}
        data = [
            PeriodValue(
                period=tag,
                start=spans[tag][0],
                end=spans[tag][1],
                value=cm.number(by_tag[tag]["value"]) if tag in by_tag else None,
                days=int(by_tag[tag]["days"]) if tag in by_tag else 0,
            )
            for tag in ("a", "b")
        ]
        notes = self._notes(metric, warnings)
        if metric.period == "mean":
            notes.append("each period value is the mean of the daily values")
        if all(item.days == 0 for item in data):
            notes.append("no rows in either period for this filter")
        trust, trust_notes = self.trust.get(metric.trust_source)
        notes += trust_notes
        value_a, value_b = data[0].value, data[1].value
        change = None if value_a is None or value_b is None else value_b - value_a
        relative = None if change is None or not value_a else change / abs(value_a)
        return PeriodComparison(
            metric_key=key,
            unit=metric.unit,
            aggregation=metric.period,
            data=data,
            change=change,
            relative_change=relative,
            source_tables=[metric.mart],
            as_of=str(last),
            row_count=len(data),
            warnings=notes,
            trust=trust,
        )

    def groups(
        self, key: str, filters: dict[str, str] | None, limit: int
    ) -> GroupedMetric:
        """One value per group of a mart without dates."""
        metric = self.metric(key)
        self._check_limit(limit)
        params, warnings = self.filter_params(metric, filters)
        result = cm.get_warehouse().run(
            self.scope, self.group_templates[key], params, row_cap=limit
        )
        data = [
            GroupValue(
                dimensions={d: str(row[d]) for d in metric.dimensions},
                value=cm.number(row["value"]),
            )
            for row in result.rows
        ]
        notes = self._notes(metric, warnings)
        if result.truncated:
            notes.append(f"the result is cut at {limit} groups; narrow the filter")
        if not data:
            notes.append("no rows for this filter")
        trust, trust_notes = self.trust.get(metric.trust_source)
        notes += trust_notes
        return GroupedMetric(
            metric_key=key,
            unit=metric.unit,
            aggregation=metric.period,
            data=data,
            source_tables=[metric.mart],
            row_count=len(data),
            truncated=result.truncated,
            warnings=notes,
            trust=trust,
        )

    def verify_bindings(self) -> list[str]:
        """Problems between metrics.yml and the live metric_definition rows."""
        result = cm.get_warehouse().run(
            self.scope, self.definitions, {"ecosystem": self.ecosystem}
        )
        live = {row["metric_key"]: row["source_mart"] for row in result.rows}
        bound = set(self.metrics)
        problems = [
            f"{k}: in metrics.yml, not in metric_definition"
            for k in sorted(bound - set(live))
        ]
        problems += [
            f"{k}: in metric_definition, not in metrics.yml"
            for k in sorted(set(live) - bound)
        ]
        problems += [
            f"{k}: mart {self.metrics[k].table} differs from {live[k]}"
            for k in sorted(set(live) & bound)
            if live[k] != self.metrics[k].table
        ]
        return problems


BINDINGS = load_metrics()
SCOPES = cm.load_scopes()
DOMAINS = {
    ecosystem: Domain(ecosystem, SCOPES[f"{ecosystem}_tools"], BINDINGS)
    for ecosystem in BINDINGS
}


# --- the energy analyses --------------------------------------------------------

ENERGY = DOMAINS["energy"]
PRICE_MART = "energy_analytics.market_price_daily"
GENERATION_MART = "energy_analytics.generation_by_carrier_daily"
SITE_MART = "energy_analytics.site_energy_weather_daily"
# The source whose quality results give the trust of each analysis.
MARKET_SOURCE = "smard"
WEATHER_SOURCE = "honda_iot"

_AREA_RANGE = (
    "t.market_area_code = :area AND t.local_date BETWEEN :date_start AND :date_end"
)
# The mean comes from the longest interval of a day; the lowest, highest and the
# volatility from the shortest one, among the days with more than one price.
PRICE_SQL = (
    "SELECT d.days AS days, d.mean_price AS mean_price, w.within_days AS within_days, "
    "w.min_price AS min_price, w.max_price AS max_price, "
    "w.mean_volatility AS mean_volatility FROM ("
    "SELECT COUNT(*) AS days, AVG(mean_price_eur_per_mwh) AS mean_price FROM ("
    "SELECT t.*, ROW_NUMBER() OVER (PARTITION BY t.local_date "
    "ORDER BY t.interval_seconds DESC) AS rn "
    f"FROM [[{PRICE_MART}]] t WHERE {_AREA_RANGE} "
    "AND t.mean_price_eur_per_mwh IS NOT NULL) WHERE rn = 1) d CROSS JOIN ("
    "SELECT COUNT(*) AS within_days, MIN(min_price_eur_per_mwh) AS min_price, "
    "MAX(max_price_eur_per_mwh) AS max_price, "
    "AVG(price_volatility_eur_per_mwh) AS mean_volatility FROM ("
    "SELECT t.*, ROW_NUMBER() OVER (PARTITION BY t.local_date "
    "ORDER BY t.interval_seconds ASC) AS rn "
    f"FROM [[{PRICE_MART}]] t WHERE {_AREA_RANGE} "
    "AND t.interval_count > 1) WHERE rn = 1) w"
)
CARRIER_SQL = (
    "SELECT carrier_key, SUM(generation_mwh) AS generation_mwh FROM ("
    "SELECT * FROM (SELECT t.*, ROW_NUMBER() OVER ("
    "PARTITION BY market_area_code, local_date, carrier_key "
    "ORDER BY resolution_seconds DESC) AS rn "
    f"FROM [[{GENERATION_MART}]] t WHERE {_AREA_RANGE}) WHERE rn = 1) "
    "GROUP BY carrier_key ORDER BY generation_mwh DESC"
)
_SITE_RANGE = (
    "(:loc = '*' OR t.location_key = :loc) "
    "AND t.local_date BETWEEN :date_start AND :date_end"
)
ENERGY_SQL = (
    "SELECT m.subsystem AS subsystem, m.unit AS unit, "
    "COUNT(DISTINCT m.local_date) AS days, SUM(m.daily_energy) AS total_energy, "
    "AVG(m.daily_energy) AS mean_per_day, "
    "COUNT(DISTINCT m.location_key) AS locations FROM ("
    "SELECT * FROM (SELECT t.*, ROW_NUMBER() OVER ("
    "PARTITION BY t.location_key, t.local_date, t.subsystem "
    "ORDER BY t.resolution_seconds DESC) AS rn "
    f"FROM [[{SITE_MART}]] t WHERE {_SITE_RANGE} "
    "AND t.channel = CONCAT(t.subsystem, '_total')) WHERE rn = 1) m "
    "GROUP BY m.subsystem, m.unit ORDER BY m.subsystem"
)
# Every row of a site day holds the same temperatures, so a day counts once.
TEMPERATURE_SQL = (
    "SELECT COUNT(DISTINCT m.local_date) AS days, "
    "AVG(m.mean_air_temperature_degc) AS mean_temp, "
    "MIN(m.min_air_temperature_degc) AS min_temp, "
    "MAX(m.max_air_temperature_degc) AS max_temp FROM ("
    "SELECT DISTINCT t.location_key, t.local_date, t.mean_air_temperature_degc, "
    "t.min_air_temperature_degc, t.max_air_temperature_degc "
    f"FROM [[{SITE_MART}]] t WHERE {_SITE_RANGE} "
    "AND t.mean_air_temperature_degc IS NOT NULL) m"
)
_AREA = ("area", "date_start", "date_end")
_LOCATION = ("loc", "date_start", "date_end")
PRICE_T = ENERGY.scope.register(cm.SqlTemplate("price statistics", PRICE_SQL, _AREA))
CARRIER_T = ENERGY.scope.register(cm.SqlTemplate("carrier totals", CARRIER_SQL, _AREA))
ENERGY_T = ENERGY.scope.register(cm.SqlTemplate("site energy", ENERGY_SQL, _LOCATION))
TEMPERATURE_T = ENERGY.scope.register(
    cm.SqlTemplate("temperature", TEMPERATURE_SQL, _LOCATION)
)


class PriceStats(BaseModel):
    model_config = ConfigDict(extra="forbid")

    days: int
    mean_eur_per_mwh: float | None
    min_eur_per_mwh: float | None
    max_eur_per_mwh: float | None
    mean_daily_volatility_eur_per_mwh: float | None


class CarrierShare(BaseModel):
    model_config = ConfigDict(extra="forbid")

    carrier_key: str
    generation_mwh: float
    share: float


class MarketConditions(BaseModel):
    model_config = ConfigDict(extra="forbid")

    market_area_code: str
    start: date
    end: date
    price: PriceStats | None
    carriers: list[CarrierShare]


class MarketConditionsResult(cm.TrustedToolResult):
    data: MarketConditions


class TemperatureStats(BaseModel):
    model_config = ConfigDict(extra="forbid")

    days: int
    mean_degc: float | None
    min_degc: float | None
    max_degc: float | None


class SubsystemEnergy(BaseModel):
    model_config = ConfigDict(extra="forbid")

    subsystem: str
    unit: str
    days: int
    total_energy: float | None
    mean_per_day: float | None


class WeatherConditions(BaseModel):
    model_config = ConfigDict(extra="forbid")

    location_key: str
    start: date
    end: date
    locations: int
    temperature: TemperatureStats | None
    energy: list[SubsystemEnergy]


class WeatherConditionsResult(cm.TrustedToolResult):
    data: WeatherConditions


@cm.guarded
def analyse_market_conditions(
    market_area_code: str = "de_lu",
    start: date | None = None,
    end: date | None = None,
) -> MarketConditionsResult:
    cm.check_text("market_area_code", market_area_code)
    start, end, last = ENERGY.span(PRICE_MART, start, end)
    params = {"area": market_area_code, "date_start": start, "date_end": end}
    warehouse = cm.get_warehouse()
    price_rows = warehouse.run(ENERGY.scope, PRICE_T, params).rows
    carrier_rows = warehouse.run(ENERGY.scope, CARRIER_T, params).rows
    row = price_rows[0] if price_rows else None
    price = None
    if row and row["days"]:
        price = PriceStats(
            days=int(row["days"]),
            mean_eur_per_mwh=cm.number(row["mean_price"]),
            min_eur_per_mwh=cm.number(row["min_price"]),
            max_eur_per_mwh=cm.number(row["max_price"]),
            mean_daily_volatility_eur_per_mwh=cm.number(row["mean_volatility"]),
        )
    total = sum(float(r["generation_mwh"] or 0) for r in carrier_rows)
    carriers = [
        CarrierShare(
            carrier_key=r["carrier_key"],
            generation_mwh=float(r["generation_mwh"] or 0),
            share=(float(r["generation_mwh"] or 0) / total) if total else 0.0,
        )
        for r in carrier_rows
    ]
    notes = [
        (
            "the daily row of the generation mart is used where the mart also "
            "holds quarter-hour rows"
        ),
    ]
    if price is None:
        notes.append("no price rows for this market area and range")
    elif int(row["within_days"] or 0) < price.days:
        notes.append(
            f"lowest, highest and volatility use {int(row['within_days'] or 0)} of "
            f"{price.days} days, the days with more than one price"
        )
    if not carriers:
        notes.append("no generation rows for this market area and range")
    trust, trust_notes = ENERGY.trust.get(MARKET_SOURCE)
    notes += trust_notes
    return MarketConditionsResult(
        data=MarketConditions(
            market_area_code=market_area_code,
            start=start,
            end=end,
            price=price,
            carriers=carriers,
        ),
        source_tables=[PRICE_MART, GENERATION_MART],
        as_of=str(last),
        row_count=len(carriers) + (1 if price else 0),
        warnings=notes,
        trust=trust,
    )


@cm.guarded
def analyse_weather_conditions(
    location_key: str = "*",
    start: date | None = None,
    end: date | None = None,
) -> WeatherConditionsResult:
    cm.check_text("location_key", location_key)
    start, end, last = ENERGY.span(SITE_MART, start, end)
    params = {"loc": location_key, "date_start": start, "date_end": end}
    warehouse = cm.get_warehouse()
    energy_rows = warehouse.run(ENERGY.scope, ENERGY_T, params).rows
    temp_rows = warehouse.run(ENERGY.scope, TEMPERATURE_T, params).rows
    temp = temp_rows[0] if temp_rows else None
    temperature = None
    if temp and temp["days"]:
        temperature = TemperatureStats(
            days=int(temp["days"]),
            mean_degc=cm.number(temp["mean_temp"]),
            min_degc=cm.number(temp["min_temp"]),
            max_degc=cm.number(temp["max_temp"]),
        )
    energy = [
        SubsystemEnergy(
            subsystem=r["subsystem"],
            unit=r["unit"],
            days=int(r["days"]),
            total_energy=cm.number(r["total_energy"]),
            mean_per_day=cm.number(r["mean_per_day"]),
        )
        for r in energy_rows
    ]
    locations = max((int(r["locations"]) for r in energy_rows), default=0)
    notes = [
        (
            "energy is the total channel of each subsystem; the other channels "
            "are parts of it"
        ),
    ]
    if locations > 1:
        notes.append("more than one location is included; give a location_key")
    if not energy:
        notes.append("no energy rows for this location and range")
    trust, trust_notes = ENERGY.trust.get(WEATHER_SOURCE)
    notes += trust_notes
    return WeatherConditionsResult(
        data=WeatherConditions(
            location_key=location_key,
            start=start,
            end=end,
            locations=locations,
            temperature=temperature,
            energy=energy,
        ),
        source_tables=[SITE_MART],
        as_of=str(last),
        row_count=len(energy) + (1 if temperature else 0),
        warnings=notes,
        trust=trust,
    )


# --- the metric tools -----------------------------------------------------------


@cm.guarded
def get_metric(
    ecosystem: str,
    metric_key: str,
    filters: dict[str, str] | None = None,
    start: date | None = None,
    end: date | None = None,
    limit: int = cm.ROW_CAP,
) -> MetricSeries:
    return DOMAINS[ecosystem].series(metric_key, filters, start, end, limit)


@cm.guarded
def compare_periods(
    ecosystem: str,
    metric_key: str,
    filters: dict[str, str] | None,
    a: tuple[date | None, date | None],
    b: tuple[date | None, date | None],
) -> PeriodComparison:
    return DOMAINS[ecosystem].compare(metric_key, filters, a, b)


@cm.guarded
def get_grouped_metric(
    ecosystem: str,
    metric_key: str,
    filters: dict[str, str] | None = None,
    limit: int = cm.ROW_CAP,
) -> GroupedMetric:
    return DOMAINS[ecosystem].groups(metric_key, filters, limit)
