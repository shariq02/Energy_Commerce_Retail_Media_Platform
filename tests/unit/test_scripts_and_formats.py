"""Unit tests for the scripts of the repository: the readers and writers under
scripts/ingestion, the download stages, the memory guard and the check of the names
in a `%run` chain.

ECRMAP -- Ecosystem-Centric Real-World Multi-Domain Analytics Platform
Author: Sharique Mohammad
Date: November 2026

`_energy_commerce_formats.py` (the listings, the parsers and the BigQuery fetch of the
energy and commerce stages in sources.yml), `_genomic_formats.py` (the readers of the
genomics source files) and `_chunk_writer.py` (the chunk rotation and the column
alignment that every staging script relies on).
`scripts/download/download_sources.py` with sources.yml (the genomics stages must cover
the genomics Bronze sources, every stage must expand without a network, and the menu
must stage the sources that are chosen), `scripts/ingestion/_memory_guard.py` (the
peak-RSS tracker and the hard safety threshold every staging script calls after each
chunk) and `scripts/utilities/check_run_chain_names.py`.
"""

from __future__ import annotations

import gzip
import importlib.util
import json
import re
import shutil
import sys
import zipfile
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

from scripts.ingestion._chunk_writer import ChunkedCSVWriter, ChunkedJSONLWriter
from scripts.ingestion._genomic_formats import (
    GTF_ATTRIBUTE_PATTERN,
    GTF_COLUMNS,
    VCF_INFO_PATTERN,
    add_fields,
    read_parquet,
    read_table,
    read_table_prefix,
    read_uniprot,
    stringify_nested,
)
from scripts.ingestion._memory_guard import MemoryLimitExceeded, PeakRSSMonitor
from tests._notebook_loader import REPO_ROOT, genomics_bronze_sources

pytestmark = [pytest.mark.unit]

ROOT = REPO_ROOT
INGESTION_DIR = ROOT / "scripts" / "ingestion"
SOURCES_FILE = ROOT / "scripts" / "download" / "sources.yml"


@pytest.fixture(scope="module")
def formats():
    sys.path.insert(0, str(INGESTION_DIR))
    try:
        spec = importlib.util.spec_from_file_location(
            "_energy_commerce_formats", INGESTION_DIR / "_energy_commerce_formats.py"
        )
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        sys.path.remove(str(INGESTION_DIR))
    return module


@pytest.fixture(scope="module")
def sources():
    return yaml.safe_load(SOURCES_FILE.read_text(encoding="utf-8"))


def _write_zip(path, members):
    with zipfile.ZipFile(path, "w") as archive:
        for name, content in members.items():
            archive.writestr(name, content)
    return path


def _first(parse, path, tag=""):
    return list(parse(path, tag))


def test_smard_tables_hold_every_series_of_the_old_download(sources):
    groups = sources["vars"]["smard_series"]
    counts = {(g["region"], g["resolution"]): len(g["filters"]) for g in groups}
    assert counts[("DE-LU", "day")] == 22
    assert counts[("DE-LU", "quarterhour")] == 18
    assert counts[("DE-LU", "hour")] == 15
    for area in ("50Hertz", "Amprion", "TenneT", "TransnetBW"):
        assert counts[(area, "day")] == 4
    recent = [g for g in groups if g["resolution"] in ("quarterhour", "hour")]
    assert {g["chunks"] for g in recent} == {104}
    assert all("chunks" not in g for g in groups if g["resolution"] == "day")


def test_smard_listing_keeps_the_last_chunks_and_skips_a_missing_series(
    formats, monkeypatch
):
    pages = {
        "https://s/5078/DE-LU/index_hour.json": json.dumps({"timestamps": [1, 2, 3]}),
        "https://s/9/DE-LU/index_hour.json": None,
    }
    monkeypatch.setattr(formats, "listing_text", lambda url: pages[url])
    monkeypatch.setattr(formats.time, "sleep", lambda seconds: None)
    variables = {
        "smard": "https://s",
        "smard_series": [
            {
                "region": "DE-LU",
                "resolution": "hour",
                "chunks": 2,
                "filters": {5078: "price", 9: "gone"},
            }
        ],
    }
    files = formats.smard_series("energy_timeseries", variables)
    assert files == [
        (
            "price|5078|DE-LU|hour",
            "https://s/5078/DE-LU/5078_DE-LU_hour_2.json",
            "price_5078_DE-LU_hour_2.json",
        ),
        (
            "price|5078|DE-LU|hour",
            "https://s/5078/DE-LU/5078_DE-LU_hour_3.json",
            "price_5078_DE-LU_hour_3.json",
        ),
    ]


def test_smard_chunk_becomes_rows_with_the_tag_columns(formats, tmp_path):
    path = tmp_path / "c.json"
    path.write_text(json.dumps({"series": [[0, 1.5], [3600000, None]]}), "utf-8")
    batches, read = _first(formats.parse_smard_chart, path, "price|5078|DE-LU|hour")[0]
    frame = batches["energy_timeseries"]
    assert list(frame.columns) == formats.SMARD_COLUMNS
    assert frame["timestamp_utc"].tolist() == [
        "1970-01-01T00:00:00+00:00",
        "1970-01-01T01:00:00+00:00",
    ]
    assert frame["filter_id"].tolist() == [5078, 5078]
    assert read == 2
    path.write_text(json.dumps({"series": []}), "utf-8")
    assert _first(formats.parse_smard_chart, path, "a|1|DE-LU|day") == [({}, 0)]


def test_dwd_stations_resolve_by_name_without_umlauts_and_need_a_current_file(
    formats, monkeypatch
):
    def station(station_id, name):
        return f"{station_id:<61}{name}"

    description = "\n".join(
        [
            "Stations_id von_datum bis_datum ... Stationsname Bundesland",
            "-" * 60,
            station("00001", "Koeln/Bonn          Nordrhein-Westfalen"),
            station("00002", "Nurnberg-Netzstall Bayern"),
            station("00003", "Nurnberg           Bayern"),
            station("00004", "Kiel-Holtenau      Schleswig-Holstein"),
        ]
    )
    active = " ".join(f"stundenwerte_TU_0000{n}_akt.zip" for n in (1, 2, 3))
    pages = {
        "https://d/air_temperature/recent/": active,
        "https://d/air_temperature/recent/TU_Stundenwerte_Beschreibung_Stationen.txt": (
            description
        ),
    }
    monkeypatch.setattr(formats, "listing_text", lambda url: pages.get(url))
    wanted = {
        "cologne": "Koeln/Bonn",
        "nuremberg": "Nurnberg ",
        "kiel": "Kiel-Holtenau",
    }
    found = formats.dwd_station_ids("https://d", wanted)
    # Kiel has no current file; "Nurnberg " does not match "Nurnberg-Netzstall".
    assert found == {"cologne": "00001", "nuremberg": "00003"}


def test_dwd_files_list_only_what_the_folders_list(formats, monkeypatch, tmp_path):
    monkeypatch.setattr(formats, "DATA_RAW_DIR", tmp_path)
    monkeypatch.setattr(
        formats, "dwd_station_ids", lambda base, wanted: {"berlin": "00433"}
    )
    pages = {
        "https://d/wind/recent/": "stundenwerte_FF_00433_akt.zip",
        "https://d/wind/historical/": "stundenwerte_FF_00433_19500101_20241231_hist.zip",
        "https://d/solar/": "stundenwerte_ST_00433_row.zip",
    }
    monkeypatch.setattr(formats, "listing_text", lambda url: pages.get(url))
    variables = {
        "dwd": "https://d",
        "dwd_stations": {"berlin": "Berlin-Tempelhof"},
        "dwd_categories": {"wind": "FF", "sun": "SD"},
        "dwd_solar_parameter": "ST",
    }
    files = formats.dwd_files("wind", variables)
    assert [(tag, name) for tag, _, name in files] == [
        ("berlin|wind|recent", "berlin_wind_recent.zip"),
        ("berlin|wind|historical", "berlin_wind_historical.zip"),
        ("berlin|solar|solar", "berlin_solar_solar.zip"),
    ]
    assert files[1][1].endswith("stundenwerte_FF_00433_19500101_20241231_hist.zip")


def test_dwd_files_use_an_extracted_folder_and_download_only_the_rest(
    formats, monkeypatch, tmp_path
):
    monkeypatch.setattr(formats, "DATA_RAW_DIR", tmp_path)
    folder = tmp_path / "dwd" / "berlin" / "wind" / "recent"
    folder.mkdir(parents=True)
    (folder / "produkt_ff.txt").write_text("x", encoding="utf-8")
    (tmp_path / "dwd" / "berlin" / "solar").mkdir()  # an empty folder is not data
    asked = []

    def listing(url):
        asked.append(url)
        return {
            "https://d/wind/historical/": (
                "stundenwerte_FF_00433_19500101_20241231_hist.zip"
            )
        }.get(url)

    monkeypatch.setattr(formats, "listing_text", listing)
    monkeypatch.setattr(
        formats, "dwd_station_ids", lambda base, wanted: {"berlin": "00433"}
    )
    variables = {
        "dwd": "https://d",
        "dwd_stations": {"berlin": "Berlin-Tempelhof"},
        "dwd_categories": {"wind": "FF"},
        "dwd_solar_parameter": "ST",
    }
    files = formats.dwd_files("wind", variables)
    assert files[0] == (
        "berlin|wind|recent",
        f"manual:{folder}",
        "berlin/wind/recent",
    )
    assert [tag for tag, _, _ in files] == [
        "berlin|wind|recent",
        "berlin|wind|historical",
    ]
    assert "https://d/wind/recent/" not in asked


def test_dwd_files_need_no_network_when_every_folder_is_local(
    formats, monkeypatch, tmp_path
):
    monkeypatch.setattr(formats, "DATA_RAW_DIR", tmp_path)
    for kind in ("recent", "historical"):
        folder = tmp_path / "dwd" / "berlin" / "wind" / kind
        folder.mkdir(parents=True)
        (folder / "produkt_ff.txt").write_text("x", encoding="utf-8")
    solar = tmp_path / "dwd" / "berlin" / "solar"
    solar.mkdir()
    (solar / "produkt_st.txt").write_text("x", encoding="utf-8")

    def no_network(*args):
        raise AssertionError("the network was asked")

    monkeypatch.setattr(formats, "listing_text", no_network)
    monkeypatch.setattr(formats, "dwd_station_ids", no_network)
    variables = {
        "dwd": "https://d",
        "dwd_stations": {"berlin": "Berlin-Tempelhof"},
        "dwd_categories": {"wind": "FF"},
        "dwd_solar_parameter": "ST",
    }
    assert len(formats.dwd_files("wind", variables)) == 3


def test_dwd_stage_datasets_are_the_categories_solar_and_the_metadata(sources, formats):
    entry = next(e for e in sources["stages"] if e["source"] == "dwd")
    expected = (
        set(sources["vars"]["dwd_categories"])
        | {"solar"}
        | set(formats.DWD_METADATA.values())
    )
    assert set(entry["datasets"]) == expected
    assert len(entry["datasets"]) == 20
    assert len(sources["vars"]["dwd_stations"]) == 28


DWD_MEMBERS = {
    "produkt_tu_stunde_1_2.txt": (
        "STATIONS_ID;MESS_DATUM;TT_TU;eor;\n433;2020010100;1.5;eor;\n"
    ),
    "Metadaten_Geographie_00433.txt": (
        "Stations_id;Stationshoehe;Stationsname;\n433;48;Berlin;\n"
    ),
    "Metadaten_Geraete_Lufttemperatur_00433.txt": (
        "Stations_id;Geraet;\n433;Thermometer;\n"
    ),
    "Metadaten_Fehlwerte_00433_2020.txt": (
        "Stations_id;Von;\n433;2020-01-01;\n"
        "generiert: 01.01.2021 -- Deutscher Wetterdienst --\n"
    ),
    "Metadaten_Fehldaten_00433_2020.txt": "Stations_id;Von;\n433;combined;\n",
    # a web copy of a metadata file is not data
    "Metadaten_Geographie_00433.html": "<html>Stations_id</html>",
}


def _dwd_zip(path):
    return _write_zip(path, DWD_MEMBERS)


def _dwd_folder(path):
    path.mkdir(parents=True)
    for name, content in DWD_MEMBERS.items():
        (path / name).write_text(content, encoding="latin-1")
    return path


def test_dwd_folder_reads_like_a_zip_and_skips_the_html_copies(formats, tmp_path):
    from_zip = _first(
        formats.dwd_zip(), _dwd_zip(tmp_path / "a.zip"), "berlin|air_temperature|recent"
    )
    from_folder = _first(
        formats.dwd_zip(), _dwd_folder(tmp_path / "a"), "berlin|air_temperature|recent"
    )
    assert [(sorted(b), n) for b, n in from_zip] == [
        (sorted(b), n) for b, n in from_folder
    ]
    names = [name for batch, _ in from_folder for name in batch]
    assert names.count("station_geography") == 1  # the .html copy is not read


def test_dwd_zip_stages_measurements_and_metadata_once_by_content(formats, tmp_path):
    parse = formats.dwd_zip()
    first = _first(parse, _dwd_zip(tmp_path / "a.zip"), "berlin|air_temperature|recent")
    datasets = {name for batch, _ in first for name in batch}
    assert datasets == {
        "air_temperature",
        "station_geography",
        "device_instrument",
        "missing_value_periods",
    }
    by_name = {name: frame for batch, _ in first for name, frame in batch.items()}
    assert by_name["air_temperature"].columns.tolist()[:3] == [
        "STATIONS_ID",
        "city",
        "MESS_DATUM",
    ]
    assert "Unnamed: 4" not in by_name["air_temperature"].columns
    assert by_name["device_instrument"]["device_category"].tolist() == [
        "Lufttemperatur"
    ]
    assert len(by_name["missing_value_periods"]) == 1  # the footer line is not a row
    second = _first(
        parse, _dwd_zip(tmp_path / "b.zip"), "berlin|air_temperature|recent"
    )
    again = {name: frame for batch, _ in second for name, frame in batch.items()}
    assert len(again["station_geography"]) == 0
    assert len(again["device_instrument"]) == 0
    assert len(again["air_temperature"]) == 1  # measurements are never deduplicated
    assert len(again["missing_value_periods"]) == 1


def test_dwd_zip_of_solar_reads_the_measurement_only(formats, tmp_path):
    path = _dwd_zip(tmp_path / "s.zip")
    batches = _first(formats.dwd_zip(), path, "berlin|solar|solar")
    assert {name for batch, _ in batches for name in batch} == {"solar"}


def test_mastr_batches_share_the_union_of_the_field_names(formats, tmp_path):
    shard_one = "<r><e><A>1</A></e><e><A>2</A><B>x</B></e></r>"
    shard_two = "<r><e><C>z</C></e></r>"
    path = _write_zip(
        tmp_path / "m.zip",
        {
            "EinheitenSolar_1.xml": shard_one,
            "EinheitenSolar_2.xml": shard_two,
            "Other_1.xml": "<r><e><Q>1</Q></e></r>",
        },
    )
    parse = formats.mastr_xml({"EinheitenSolar": "einheiten_solar", "Missing": "x"})
    batches = _first(parse, path, "20260904")
    assert len(batches) == 1
    frame = batches[0][0]["einheiten_solar"]
    assert list(frame.columns) == ["A", "B", "C"]
    assert len(frame) == 3
    assert batches[0][1] == 3


def test_mastr_export_link_is_read_from_the_page(formats, monkeypatch):
    page = (
        '<a href="https://download.marktstammdatenregister.de/'
        'Gesamtdatenexport_20260904_26.1.zip">x</a>'
    )
    monkeypatch.setattr(formats, "listing_text", lambda url: page)
    files = formats.mastr_export("einheiten_solar", {"mastr_page": "https://m"})
    assert files == [
        (
            "20260904",
            "https://download.marktstammdatenregister.de/Gesamtdatenexport_20260904_26.1.zip",
            "Gesamtdatenexport_20260904_26.1.zip",
        )
    ]
    monkeypatch.setattr(formats, "listing_text", lambda url: "no link")
    with pytest.raises(RuntimeError):
        formats.mastr_export("einheiten_solar", {"mastr_page": "https://m"})


def test_power_plant_header_is_found_by_content_and_footnotes_are_dropped(
    formats, tmp_path
):
    path = tmp_path / "k.csv"
    path.write_text(
        "Kraftwerksliste;;;\n"
        "Datensatztyp;EinheitMastrNummer;Anlagenbetreiber*;Energietraeger\n"
        "Kraftwerk;SEE1;Betreiber A;Wind\n"
        "Stand 01.01.2026;;;\n",
        encoding="latin-1",
    )
    batches, read = _first(formats.parse_power_plant_list, path, "kraftwerksliste")[0]
    frame = batches["kraftwerksliste"]
    assert list(frame.columns) == [
        "Datensatztyp",
        "EinheitMastrNummer",
        "Anlagenbetreiber",
        "Energietraeger",
    ]
    assert frame["EinheitMastrNummer"].tolist() == ["SEE1"]
    assert read == 1


def test_power_plant_file_without_a_header_row_fails(formats, tmp_path):
    path = tmp_path / "k.csv"
    path.write_text("a;b\n1;2\n", encoding="latin-1")
    with pytest.raises(RuntimeError):
        formats.power_plant_table(path)


def test_redispatch_archive_gets_the_regime_column_first(formats, tmp_path):
    path = _write_zip(tmp_path / "r.zip", {"measures.csv": "﻿a;b\n1;2\n"})
    batches, read = _first(formats.parse_redispatch, path, "archive_2013_2020")[0]
    frame = batches["redispatch_measures"]
    assert list(frame.columns) == ["coverage_regime", "a", "b"]
    assert frame["coverage_regime"].tolist() == ["archive_2013_2020"]
    assert read == 1


def _vg250_zip(tmp_path, rows):
    openpyxl = pytest.importorskip("openpyxl")
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.title = "VG250_PK"
    sheet.append(["Municipality points"])
    sheet.append(["LKZ", "AGS", "GEN", "LON_DEZ", "LAT_DEZ"])
    for row in rows:
        sheet.append(row)
    workbook_path = tmp_path / "v.xlsx"
    workbook.save(workbook_path)
    return _write_zip(
        tmp_path / "v.zip", {"verwaltungsgebiete.xlsx": workbook_path.read_bytes()}
    )


def test_vg250_points_keep_the_key_padded_and_the_coordinates(formats, tmp_path):
    rows = [
        ["DE", "01001000", "A", 9.43, 54.78],
        ["DE", 2000000, "B", 10.0, 53.55],
        [None] * 5,
    ]
    path = _vg250_zip(tmp_path, rows)
    batches, read = _first(formats.parse_vg250_points, path, "12-31")[0]
    frame = batches["municipality_point"]
    assert list(frame.columns) == ["AGS", "LON_DEZ", "LAT_DEZ"]
    assert frame["AGS"].tolist() == ["01001000", "02000000"]
    assert frame["LON_DEZ"].tolist() == ["9.43", "10"]
    assert read == 2


def test_vg250_point_with_a_coordinate_that_is_no_number_stops_the_stage(
    formats, tmp_path
):
    path = _vg250_zip(tmp_path, [["DE", "01001000", "A", "9,43", 54.78]])
    with pytest.raises(ValueError):
        _first(formats.parse_vg250_points, path, "12-31")


def test_ga4_event_keeps_the_allowlists_and_flattens_the_scalars(formats):
    row = {
        "event_name": "purchase",
        "event_date": "20210101",
        "user_pseudo_id": "u",
        "event_params": [{"key": "ga_session_id"}, {"key": "debug_mode"}],
        "ecommerce": {"transaction_id": "t1", "purchase_revenue": 5.0, "other": 1},
        "items": [{"item_id": "i", "coupon": "x"}, {"coupon": "y"}],
        "geo": {"country": "US", "region": "CA"},
        "device": {"category": "mobile", "web_info": {"browser": "Chrome"}},
        "traffic_source": {"source": "google", "medium": "organic"},
        "platform": "WEB",
    }
    kept = formats.project_ga4_event(row)
    assert kept["event_params"] == [{"key": "ga_session_id"}]
    assert kept["ecommerce"] == {"transaction_id": "t1", "purchase_revenue": 5.0}
    assert kept["items"] == [{"item_id": "i"}]
    assert kept["geo_country"] == "US"
    assert kept["geo_region"] == "CA"
    assert kept["device_browser"] == "Chrome"
    assert kept["traffic_medium"] == "organic"
    assert kept["platform"] == "WEB"
    assert "geo_city" not in kept
    assert formats.project_ga4_event({"event_name": "page_view"}) is None


def test_ga4_day_file_yields_retained_records_and_counts_every_line(formats, tmp_path):
    path = tmp_path / "events_20210101.jsonl"
    path.write_text(
        '{"event_name": "purchase", "event_date": "20210101"}\n'
        '{"event_name": "page_view"}\n'
        "not json\n"
        "\n",
        encoding="utf-8",
    )
    batches, read = _first(formats.parse_ga4_events, path, "20210101")[0]
    assert [r["event_name"] for r in batches["events"]] == ["purchase"]
    assert read == 3


def test_ga4_day_files_in_raw_are_listed_without_asking_bigquery(
    formats, monkeypatch, tmp_path
):
    monkeypatch.setattr(formats, "DATA_RAW_DIR", tmp_path)
    raw = tmp_path / "ga4"
    raw.mkdir()
    for name in ("events_20201102.jsonl", "events_20201101.jsonl", "notes.txt"):
        (raw / name).write_text("{}", encoding="utf-8")

    def no_client():
        raise AssertionError("BigQuery was asked")

    monkeypatch.setattr(formats, "bigquery_client", no_client)
    variables = {"ga4_project": "p", "ga4_dataset": "d"}
    assert formats.ga4_tables("events", variables) == [
        ("20201101", "bigquery:p.d.events_20201101", "events_20201101.jsonl"),
        ("20201102", "bigquery:p.d.events_20201102", "events_20201102.jsonl"),
    ]


def test_bigquery_fetch_does_not_fetch_a_day_file_that_exists(
    formats, monkeypatch, tmp_path
):
    def no_client():
        raise AssertionError("BigQuery was asked")

    monkeypatch.setattr(formats, "bigquery_client", no_client)
    dest = tmp_path / "events_20201101.jsonl"
    dest.write_text('{"a": 1}\n', encoding="utf-8")
    facts = formats.fetch_bigquery("bigquery:p.d.events_20201101", dest, 60)
    assert facts == {"bytes": dest.stat().st_size, "last_modified": ""}
    assert dest.read_text(encoding="utf-8") == '{"a": 1}\n'


def test_ga4_tables_are_listed_as_bigquery_urls(formats, monkeypatch, tmp_path):
    pytest.importorskip("google.cloud.bigquery")
    monkeypatch.setattr(formats, "DATA_RAW_DIR", tmp_path)
    ids = ("events_20210102", "events_intraday_1", "events_20210101", "x")
    tables = [type("T", (), {"table_id": i}) for i in ids]
    client = type("C", (), {"list_tables": lambda self, reference: tables})()
    monkeypatch.setattr(formats, "bigquery_client", lambda: client)
    variables = {"ga4_project": "p", "ga4_dataset": "d"}
    assert formats.ga4_tables("events", variables) == [
        ("20210101", "bigquery:p.d.events_20210101", "events_20210101.jsonl"),
        ("20210102", "bigquery:p.d.events_20210102", "events_20210102.jsonl"),
    ]


def test_bigquery_fetch_writes_json_lines_and_returns_the_size(
    formats, monkeypatch, tmp_path
):
    def row(values):
        return type("R", (), {"items": lambda self: values.items()})()

    rows = [row({"a": 1}), row({"a": 2})]
    queries = []

    class Job:
        def result(self):
            return rows

    class Client:
        def query(self, sql, location):
            queries.append((sql, location))
            return Job()

    monkeypatch.setattr(formats, "bigquery_client", lambda: Client())
    dest = tmp_path / "raw" / "t.jsonl"
    facts = formats.fetch_bigquery("bigquery:p.d.events_1", dest, 60)
    assert queries == [("SELECT * FROM `p.d.events_1`", "US")]
    assert dest.read_text(encoding="utf-8").splitlines() == ['{"a": 1}', '{"a": 2}']
    assert facts["bytes"] == dest.stat().st_size


def test_events_csv_sets_the_columns_by_name(formats, tmp_path):
    path = tmp_path / "e.csv"
    path.write_text("b,a\n2,1\n", encoding="utf-8")
    parse = formats.events_csv("events", ["a", "b", "c"])
    batches, read = _first(parse, path)[0]
    assert list(batches["events"].columns) == ["a", "b", "c"]
    assert batches["events"].iloc[0]["a"] == 1
    assert batches["events"]["c"].isna().all()
    assert read == 1


def test_honda_file_gets_its_frequency_and_the_dataset_column_order(formats, tmp_path):
    path = tmp_path / "weather.csv.gz"
    with gzip.open(path, "wt", encoding="utf-8") as handle:
        handle.write("datetime_utc,Igm,Ta\n2024-01-01,5,1\n")
    parse = formats.honda_iot({"weather": ["frequency", "datetime_utc", "Ta", "Igm"]})
    batches, read = _first(parse, path, "15min:weather")[0]
    frame = batches["weather"]
    assert list(frame.columns) == ["frequency", "datetime_utc", "Ta", "Igm"]
    assert frame.iloc[0].tolist() == ["15min", "2024-01-01", 1, 5]
    assert read == 1


def test_honda_stage_lists_every_dataset_for_each_frequency(sources):
    entry = next(e for e in sources["stages"] if e["source"] == "honda_iot")
    assert set(entry["parser"]["columns"]) == set(entry["datasets"])
    tags = [
        item["tag"].format(item=name)
        for item in entry["files"]
        for name in item["each"]
    ]
    assert len(tags) == 21
    assert {tag.split(":")[0] for tag in tags} == {"1min", "15min", "1h"}


# --- the readers of the genomics source files -----------------------------------


def _gz(path, text):
    with gzip.open(path, "wt", encoding="utf-8") as f:
        f.write(text)
    return path


def _plain(path, text):
    path.write_text(text, encoding="utf-8")
    return path


def test_hash_header_and_trailing_separator_with_text_kept(tmp_path):
    path = _gz(
        tmp_path / "MGCONSO.RRF.gz",
        "#CUI|SAB|STR|SUPPRESS|\nC1|HPO|Acute abdomen|N|\nC2||NA|Y|\n",
    )
    frame = pd.concat(read_table(path, sep="|"))

    assert list(frame.columns) == ["CUI", "SAB", "STR", "SUPPRESS"]
    assert frame.loc[1, "STR"] == "NA"  # text stays text
    assert pd.isna(frame.loc[1, "SAB"])  # an empty field becomes null


def test_comment_lines_before_the_header_are_skipped(tmp_path):
    path = _plain(
        tmp_path / "variation_allele.txt",
        "##Mapping report\n"
        "#VariationID:   the identifier\n"
        "#VariationID\tType\tAlleleID\n"
        "2\tVariant\t15041\n",
    )
    frame = pd.concat(read_table(path))

    assert list(frame.columns) == ["VariationID", "Type", "AlleleID"]
    assert frame["AlleleID"].tolist() == ["15041"]


def test_a_quoted_field_keeps_its_separator_and_loses_its_quotes(tmp_path):
    path = _plain(
        tmp_path / "studies.txt",
        'nct_id|brief_title|overall_status\nNCT1|"Trial A | B ""x"""|COMPLETED\n',
    )
    quoted = pd.concat(read_table(path, sep="|", quoted=True))
    plain = pd.concat(read_table(path, sep="|"))

    assert quoted.loc[0, "brief_title"] == 'Trial A | B "x"'
    assert quoted.loc[0, "overall_status"] == "COMPLETED"
    assert plain.loc[0, "brief_title"].startswith('"')  # the default stays as it was


def test_skip_lines_finds_the_gct_header(tmp_path):
    path = _plain(
        tmp_path / "median.gct",
        "#1.2\n1\t1\nName\tDescription\tLiver\nENSG1\tA1BG\t0.5\n",
    )
    frame = pd.concat(read_table(path, skip_lines=2))

    assert list(frame.columns) == ["Name", "Description", "Liver"]
    assert frame["Liver"].tolist() == ["0.5"]


def test_gtf_rows_and_attributes(tmp_path):
    path = _gz(
        tmp_path / "annotation.gtf.gz",
        "##format: gtf\n"
        'chr1\tHAVANA\tgene\t11121\t24894\t.\t+\t.\tgene_id "ENSG1"; gene_name "DDX11L16"; level 2;\n'
        'chr1\tHAVANA\ttranscript\t11426\t14409\t.\t+\t.\tgene_id "ENSG1"; transcript_id "ENST1";  gene_name "DDX11L16";\n',
    )
    frame = pd.concat(read_table(path, names=GTF_COLUMNS))
    frame = add_fields(
        frame,
        "attributes",
        ["gene_id", "transcript_id", "gene_name"],
        GTF_ATTRIBUTE_PATTERN,
    )

    assert frame["feature"].tolist() == ["gene", "transcript"]
    assert frame["transcript_id"].isna().tolist() == [True, False]
    assert frame["gene_name"].tolist() == ["DDX11L16", "DDX11L16"]


def test_vcf_header_and_info_fields(tmp_path):
    path = _gz(
        tmp_path / "study.vcf.gz",
        "##fileformat=VCFv4.1\n"
        "#CHROM\tPOS\tID\tREF\tALT\tQUAL\tFILTER\tINFO\n"
        "1\t10001\tnssv1\tT\t<DEL>\t.\t.\tSVTYPE=DEL;IMPRECISE;CIEND=0,.;END=5532775;SVLEN=-5522775\n",
    )
    frame = pd.concat(read_table(path))
    frame = add_fields(frame, "INFO", ["SVTYPE", "END", "SVLEN"], VCF_INFO_PATTERN)

    assert frame.columns[0] == "CHROM"
    assert frame.loc[0, ["SVTYPE", "END", "SVLEN"]].tolist() == [
        "DEL",
        "5532775",
        "-5522775",
    ]


def test_prefix_reader_keeps_only_matching_lines(tmp_path):
    path = _gz(
        tmp_path / "gene2refseq.gz",
        "#tax_id\tGeneID\n23\t1\n9606\t2\n9606\t3\n",
    )
    batches = list(read_table_prefix(path, "9606\t"))
    frame = pd.concat(batch for batch, _ in batches)

    assert frame["GeneID"].tolist() == ["2", "3"]
    assert sum(scanned for _, scanned in batches) == 3


def test_parquet_is_read_in_batches(tmp_path):
    path = tmp_path / "test.parquet"
    pq.write_table(pa.table({"chrom": ["1", "2", "3"], "pos": [10, 20, 30]}), path)
    frames = list(read_parquet(path, chunksize=2))

    assert [len(frame) for frame in frames] == [2, 1]
    assert pd.concat(frames)["pos"].tolist() == [10, 20, 30]


def test_uniprot_keeps_human_entries_and_listed_features(tmp_path):
    lines = [
        "ID   P53_HUMAN               Reviewed;         393 AA.",
        "AC   P04637; Q15086;",
        "DE   RecName: Full=Cellular tumor antigen p53 {ECO:0000305};",
        "GN   Name=TP53 {ECO:0000312}; Synonyms=P53;",
        "OX   NCBI_TaxID=9606;",
        f"FT   {'DOMAIN':<16}94..292",
        "FT" + " " * 19 + '/note="DNA-binding"',
        f"FT   {'CHAIN':<16}1..393",
        "SQ   SEQUENCE   393 AA;",
        "     MEEPQSDPSV EPPLSQETFS",
        "     DLWKLLPENN",
        "//",
        "ID   P53_MOUSE               Reviewed;         390 AA.",
        "AC   P02340;",
        "OX   NCBI_TaxID=10090;",
        "//",
    ]
    path = _gz(tmp_path / "uniprot_sprot.dat.gz", "\n".join(lines) + "\n")
    batches = list(read_uniprot(path, "9606", {"DOMAIN"}))
    entries = [entry for batch in batches for entry in batch[0]]
    features = [feature for batch in batches for feature in batch[1]]

    assert entries == [
        {
            "entry_name": "P53_HUMAN",
            "sequence_length": "393",
            "accession": "P04637",
            "protein_name": "Cellular tumor antigen p53",
            "gene_name": "TP53",
            "tax_id": "9606",
            "sequence": "MEEPQSDPSVEPPLSQETFSDLWKLLPENN",
        }
    ]
    assert features == [
        {
            "accession": "P04637",
            "feature_type": "DOMAIN",
            "location": "94..292",
            "qualifiers": '/note="DNA-binding"',
        }
    ]
    assert sum(batch[2] for batch in batches) == 2


def test_nested_parquet_values_become_text_and_scalars_stay(tmp_path):
    path = tmp_path / "nested.parquet"
    pq.write_table(
        pa.table(
            {
                "id": ["a", "b"],
                "score": [1.5, None],
                "idx": [[1, 2], None],
                "detail": [{"x": 1, "y": [3]}, None],
                "blob": [b"\x00\x01", None],
            }
        ),
        path,
    )
    frame = stringify_nested(pd.concat(read_parquet(path)))

    assert frame.loc[0, "idx"] == "[1, 2]"
    assert json.loads(frame.loc[0, "detail"]) == {"x": 1, "y": [3]}
    assert frame.loc[0, "blob"] == "AAE="
    assert pd.isna(frame.loc[1, "idx"])
    assert frame.loc[0, "score"] == 1.5
    assert list(frame["id"]) == ["a", "b"]


# --- the chunk writers ------------------------------------------------------------


def test_csv_writer_writes_header_once_across_multiple_write_calls(tmp_path):
    writer = ChunkedCSVWriter(tmp_path, source="test", dataset="rows", max_rows=1000)
    writer.write(pd.DataFrame({"a": [1, 2], "b": ["x", "y"]}))
    writer.write(pd.DataFrame({"a": [3], "b": ["z"]}))
    writer.close()

    assert len(writer.chunk_paths) == 1
    content = writer.chunk_paths[0].read_text(encoding="utf-8")
    assert content.count("a,b") == 1  # header appears once, not once per write()
    assert writer.total_rows == 3


def test_csv_writer_with_compress_writes_one_valid_gzip_file_per_chunk(tmp_path):
    writer = ChunkedCSVWriter(
        tmp_path, source="test", dataset="rows", max_rows=1000, compress=True
    )
    writer.write(pd.DataFrame({"a": [1, 2], "b": ["x", "y"]}))
    writer.write(pd.DataFrame({"a": [3], "b": ["z"]}))  # a second gzip member
    writer.close()

    assert writer.chunk_paths[0].name == "test_rows_chunk_00001.csv.gz"
    with gzip.open(writer.chunk_paths[0], "rt", encoding="utf-8") as handle:
        content = handle.read()
    assert content.count("a,b") == 1
    assert writer.total_rows == 3


def test_csv_writer_rotates_to_a_new_chunk_at_the_row_limit(tmp_path):
    writer = ChunkedCSVWriter(tmp_path, source="test", dataset="rows", max_rows=2)
    writer.write(pd.DataFrame({"a": [1, 2, 3, 4, 5]}))
    writer.close()

    assert len(writer.chunk_paths) == 3  # 2 + 2 + 1 rows across 3 chunks
    assert writer.total_rows == 5
    for path in writer.chunk_paths:
        assert path.exists()


def test_csv_writer_locks_column_order_on_first_batch_and_rejects_drift(tmp_path):
    writer = ChunkedCSVWriter(tmp_path, source="test", dataset="rows", max_rows=1000)
    writer.write(pd.DataFrame({"a": [1], "b": [2]}))
    with pytest.raises(RuntimeError, match="absent from the locked schema"):
        writer.write(pd.DataFrame({"a": [1], "c": [2]}))
    writer.close()


def test_csv_writer_with_explicit_columns_reindexes_a_partial_batch(tmp_path):
    writer = ChunkedCSVWriter(
        tmp_path, source="test", dataset="rows", max_rows=1000, columns=["a", "b", "c"]
    )
    # MaStR-style batch: only the fields this particular record happened to have
    writer.write(pd.DataFrame({"a": [1], "c": [3]}))
    writer.close()

    content = writer.chunk_paths[0].read_text(encoding="utf-8")
    assert content.splitlines()[0] == "a,b,c"


def test_csv_writer_unknown_column_with_explicit_columns_raises(tmp_path):
    writer = ChunkedCSVWriter(
        tmp_path, source="test", dataset="rows", max_rows=1000, columns=["a", "b"]
    )
    with pytest.raises(RuntimeError, match="absent from the locked schema"):
        writer.write(pd.DataFrame({"a": [1], "unexpected": [2]}))


def test_jsonl_writer_writes_one_record_per_line(tmp_path):
    writer = ChunkedJSONLWriter(
        tmp_path, source="test", dataset="events", max_rows=1000
    )
    writer.write([{"event": "view_item", "id": 1}, {"event": "purchase", "id": 2}])
    writer.close()

    assert len(writer.chunk_paths) == 1
    lines = writer.chunk_paths[0].read_text(encoding="utf-8").splitlines()
    assert len(lines) == 2
    assert json.loads(lines[0]) == {"event": "view_item", "id": 1}
    assert json.loads(lines[1]) == {"event": "purchase", "id": 2}


def test_jsonl_writer_rotates_to_a_new_chunk_at_the_row_limit(tmp_path):
    writer = ChunkedJSONLWriter(tmp_path, source="test", dataset="events", max_rows=2)
    writer.write([{"id": i} for i in range(5)])
    writer.close()

    assert len(writer.chunk_paths) == 3
    total_lines = sum(
        len(p.read_text(encoding="utf-8").splitlines()) for p in writer.chunk_paths
    )
    assert total_lines == 5


DOWNLOAD_DIR = ROOT / "scripts" / "download"


@pytest.fixture(scope="module")
def genomics():
    sys.path.insert(0, str(DOWNLOAD_DIR))
    try:
        spec = importlib.util.spec_from_file_location(
            "download_sources", DOWNLOAD_DIR / "download_sources.py"
        )
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        sys.path.remove(str(DOWNLOAD_DIR))
    return module


@pytest.fixture(scope="module")
def config(genomics):
    return genomics.load_sources()


def _files(genomics, config, source, dataset):
    entry = next(
        e
        for e in config["stages"]
        if e["source"] == source and e["datasets"] == [dataset]
    )
    return genomics.stage_files(entry, config["vars"])


def test_stages_cover_every_bronze_dataset(config):
    staged: dict[str, set[str]] = {}
    for entry in config["stages"]:
        if entry.get("ecosystem", "genomics") != "genomics":
            continue
        staged.setdefault(entry["source"], set()).update(entry["datasets"])
    expected = {s: set(d) for s, d in genomics_bronze_sources().items()}
    assert staged == expected


def test_a_stage_key_is_used_once(config):
    keys = [(e["source"], "+".join(e["datasets"])) for e in config["stages"]]
    assert len(keys) == len(set(keys))


def test_capped_datasets_belong_to_their_stage(config):
    for entry in config["stages"]:
        assert set(entry.get("capped", [])) <= set(entry["datasets"])


def test_every_parser_is_built(genomics, config):
    for entry in config["stages"]:
        assert callable(genomics.build_parser(entry["parser"])), entry["source"]


def test_unknown_parser_name_fails(genomics):
    with pytest.raises(KeyError):
        genomics.build_parser("no_such_parser")


def test_every_stage_expands_to_files(genomics, config, monkeypatch):
    monkeypatch.setattr(
        genomics,
        "open_targets_parts",
        lambda dataset, variables: [("26.09", f"https://x/{dataset}/a.parquet", "a")],
    )
    monkeypatch.setitem(
        genomics.LISTINGS, "opentargets_parts", genomics.open_targets_parts
    )
    monkeypatch.setitem(
        genomics.LISTINGS,
        "encode_re2g",
        lambda dataset, variables: [("liver", "https://x/a.tsv.gz", "a.tsv.gz")],
    )
    for name in ("smard_series", "dwd_files", "mastr_export"):
        monkeypatch.setitem(
            genomics.LISTINGS,
            name,
            lambda dataset, variables: [("t", "https://x/a.zip", "a.zip")],
        )
    monkeypatch.setitem(
        genomics.LISTINGS,
        "ga4_tables",
        lambda dataset, variables: [("20210131", "bigquery:p.d.t", "t.jsonl")],
    )
    for entry in config["stages"]:
        files = genomics.stage_files(entry, config["vars"])
        label = f"{entry['source']}/{entry['datasets']}"
        assert files, label
        names = [name for _, _, name in files]
        assert len(names) == len(set(names)), label
        for _, url, name in files:
            assert not re.search(r"[{}]", url + name), label
            assert url.startswith(("https://", "manual:", "bigquery:")), label


@pytest.mark.parametrize(
    ("source", "dataset", "count"),
    [
        ("clinvar", "variant_summary", 9),
        ("ddinter", "interactions", 8),
        ("dbvar", "variants", 3),
        ("reactome", "pathway_mappings", 2),
        ("clinvar_vs_benign", "variants", 4),
        ("spectralbio", "variants", 3),
        ("maps_embeddings", "metadata", 9),
        ("gnomad", "variants", 24),
        ("tahoe", "pseudobulk_differential_expression", 1026),
    ],
)
def test_file_counts(genomics, config, source, dataset, count):
    assert len(_files(genomics, config, source, dataset)) == count


def test_snapshot_tags_and_order(genomics, config):
    files = _files(genomics, config, "clinvar", "variant_summary")
    assert [tag for tag, _, _ in files] == [
        "current",
        "2026-01",
        "2025-01",
        "2024-01",
        "2023-01",
        "2022-01",
        "2021-01",
        "2020-01",
        "2019-01",
    ]
    assert files[-1][1].endswith("/archive/2019/variant_summary_2019-01.txt.gz")


def test_benchmark_models_come_before_the_test_file(genomics, config):
    files = _files(genomics, config, "clinvar_vs_benign", "variants")
    assert [tag for tag, _, _ in files][-1] == "test"
    assert files[0][1].endswith("/predictions/GPN-Star-V100.parquet")


def test_urls_fill_their_variables(genomics, config):
    links = _files(genomics, config, "string", "protein_links")[0]
    assert links == (
        "",
        (
            "https://stringdb-downloads.org/download/protein.links.detailed.v12.5/"
            "9606.protein.links.detailed.v12.5.txt.gz"
        ),
        "9606.protein.links.detailed.v12.5.txt.gz",
    )
    gencode = _files(genomics, config, "gencode", "annotation")[0]
    assert gencode[2] == "gencode.v50.basic.annotation.gtf.gz"
    last = _files(genomics, config, "tahoe", "pseudobulk_differential_expression")[-1]
    assert last[1].endswith("train-01025-of-01026.parquet")
    assert last[2] == "pseudobulk_differential_expression_01025.parquet"
    chembl = _files(genomics, config, "chembl", "compounds")[0]
    assert chembl[0] == "37"


def test_manual_file_keeps_its_prefix(genomics, config):
    fda = _files(genomics, config, "fda", "pgx_biomarkers")[0]
    assert fda[1].startswith("manual:https://www.fda.gov/")


def test_filters_named_in_the_stages_exist(genomics, config):
    for entry in config["stages"]:
        keep = (
            entry["parser"].get("keep") if isinstance(entry["parser"], dict) else None
        )
        assert keep is None or keep in genomics.FILTERS


def test_open_targets_listing_reads_the_parquet_links(genomics, config, monkeypatch):
    class Page:
        text = (
            '<a href="part-1.parquet">1</a><a href="?C=N">sort</a>'
            '<a href="part-0.parquet">0</a><a href="part-1.parquet">1</a>'
        )

    monkeypatch.setattr(genomics.requests, "get", lambda url, timeout: Page())
    parts = genomics.open_targets_parts("target", config["vars"])
    assert [name for _, _, name in parts] == ["part-0.parquet", "part-1.parquet"]
    assert parts[0][0] == "26.09"
    assert parts[0][1].endswith("/output/target/part-0.parquet")


def test_windows_group_close_positions(genomics):
    assert genomics.windows([1, 2, 500, 5000, 5001]) == [[1, 2, 500], [5000, 5001]]


def test_table_keeps_a_fixed_column_set(genomics, tmp_path):
    table = tmp_path / "e.tsv"
    table.write_text(
        "#chr\tstart\textra\tTargetGeneEnsembl_ID\n1\t5\tx\tENSG1\n", encoding="utf-8"
    )
    parse = genomics.table(
        "links",
        tag_column="biosample",
        rename={"TargetGeneEnsembl_ID": "TargetGeneEnsemblID"},
        columns=["chr", "start", "TargetGeneEnsemblID", "Score"],
    )
    batches, _ = next(parse(table, "liver"))
    frame = batches["links"]
    assert list(frame.columns) == [
        "biosample",
        "chr",
        "start",
        "TargetGeneEnsemblID",
        "Score",
    ]
    assert frame.iloc[0]["TargetGeneEnsemblID"] == "ENSG1"
    assert frame["Score"].isna().all()


def test_csv_names_the_empty_first_header(genomics, tmp_path):
    table = tmp_path / "ages.csv"
    table.write_text(",Eukaryota,modeAge\nP1,1.0,Eukaryota\n", encoding="utf-8")
    parse = genomics.csv("consensus", rename={"Unnamed: 0": "protein_accession"})
    batches, rows = next(parse(table, "master"))
    assert list(batches["consensus"].columns) == [
        "protein_accession",
        "Eukaryota",
        "modeAge",
    ]
    assert rows == 1


def test_iedb_keeps_human_rows_and_named_columns(genomics, tmp_path):
    archive = tmp_path / "i.zip"
    with zipfile.ZipFile(archive, "w") as handle:
        handle.writestr(
            "i.csv",
            (
                "Assay ID,Host,Host,Assay\n"
                "IEDB IRI,Name,IRI,Units\n"
                "a1,Homo sapiens (human),h1,nM\n"
                "a2,Mus musculus,m1,nM\n"
            ),
        )
    parse = genomics.iedb("ligands", columns=["Assay ID | IEDB IRI", "Host | Name"])
    batches, read = next(parse(archive, "v3"))
    frame = batches["ligands"]
    assert read == 2
    assert list(frame.columns) == ["Assay ID | IEDB IRI", "Host | Name"]
    assert frame["Assay ID | IEDB IRI"].tolist() == ["a1"]


def test_homologies_split_paralogues_and_orthologues(genomics, tmp_path):
    table = tmp_path / "h.tsv"
    table.write_text(
        (
            "gene_stable_id\tspecies\thomology_type\thomology_species\n"
            "G1\thomo_sapiens\twithin_species_paralog\thomo_sapiens\n"
            "G1\thomo_sapiens\tortholog_one2one\tmus_musculus\n"
            "G1\thomo_sapiens\tortholog_one2one\tpan_troglodytes\n"
        ),
        encoding="utf-8",
    )
    parse = genomics.homologies(["mus_musculus"])
    batches, read = next(parse(table, "116"))
    assert read == 3
    assert batches["paralogues"]["homology_species"].tolist() == ["homo_sapiens"]
    assert batches["orthologues"]["homology_species"].tolist() == ["mus_musculus"]


def test_energy_charts_months_cover_the_window(genomics, config):
    months = genomics.energy_charts_months("physical_flows", config["vars"])
    assert months[0][1].endswith("start=2024-11-01&end=2024-11-30")
    assert months[-1][1].endswith("start=2026-11-01&end=2026-11-12")
    assert len(months) == 25


def test_era5_batches_cover_the_window_and_every_cell(genomics, config):
    variables = config["vars"]
    files = genomics.era5_batches("wind_100m_daily", variables)
    per_year = -(-len(variables["era5_cells"]) // variables["era5_batch_size"])
    assert len(files) == per_year * 9
    assert "start_date=2018-10-01&end_date=2018-12-31" in files[0][1]
    assert "start_date=2026-01-01&end_date=2026-11-12" in files[-1][1]
    first_year = [url for tag, url, _ in files if tag.startswith("2018-")]
    latitudes = [
        value
        for url in first_year
        for value in url.split("latitude=")[1].split("&")[0].split(",")
    ]
    assert len(latitudes) == len(variables["era5_cells"])


def test_era5_daily_rows_hold_the_mean_and_the_mean_cube(genomics, tmp_path):
    hourly = {
        "time": ["2024-01-01T00:00", "2024-01-01T01:00", "2024-01-02T00:00"],
        "wind_speed_100m": [2.0, 4.0, 3.0],
    }
    path = tmp_path / "era5.json"
    cell = {"latitude": 52.5, "longitude": 13.5, "hourly": hourly}
    path.write_text(json.dumps([cell]), encoding="utf-8")
    ((frames, read),) = genomics.parse_era5_daily(path, "2024-01")
    first = frames["wind_100m_daily"].iloc[0]
    assert read == 2
    assert first["date"] == "2024-01-01" and first["hours"] == "2"
    assert float(first["wind_speed_100m_mean"]) == 3.0
    assert float(first["wind_speed_100m_cubed_mean"]) == 36.0


def test_parquet_rows_keeps_the_columns_and_the_listed_zones(genomics, tmp_path):
    path = tmp_path / "zone_daily.parquet"
    pd.DataFrame(
        {
            "zone_key": ["DE_LU", "ES"],
            "local_date": ["2024-01-01", "2024-01-01"],
            "price_eur_mean": [1.5, 2.5],
            "hours_in_day": [24, 24],
        }
    ).to_parquet(path)
    parse = genomics.parquet_rows(
        "zone_daily",
        ["zone_key", "local_date", "price_eur_mean"],
        key="zone_key",
        values=["DE_LU"],
    )
    ((frames, read),) = parse(path, "zone_daily")
    frame = frames["zone_daily"]
    assert read == 1
    assert list(frame.columns) == ["zone_key", "local_date", "price_eur_mean"]
    assert frame.iloc[0].tolist() == ["DE_LU", "2024-01-01", "1.5"]


def test_needs_staging_refreshes_only_marked_stages(genomics, monkeypatch):
    monkeypatch.setattr(genomics, "recorded", lambda: {("clinvar", "variant_summary")})
    monkeypatch.setattr(genomics, "recorded_tags", lambda s, d: {"current"})
    entry = {"source": "clinvar", "datasets": ["variant_summary"]}
    files = [("current", "u", "f"), ("2019-01", "u", "g")]
    assert not genomics.needs_staging(entry, files)
    assert genomics.needs_staging({**entry, "refresh_when_files_added": True}, files)
    assert not genomics.needs_staging(
        {**entry, "refresh_when_files_added": True}, files[:1]
    )


def _entry(config, source, dataset):
    return next(
        e
        for e in config["stages"]
        if e["source"] == source and e["datasets"] == [dataset]
    )


def test_faers_lists_ten_quarters_and_refreshes_when_one_is_added(genomics, config):
    entry = next(e for e in config["stages"] if e["source"] == "faers")
    files = genomics.stage_files(entry, config["vars"])
    assert [tag for tag, _, _ in files] == [
        f"{year}q{q}" for year in (2024, 2025) for q in (1, 2, 3, 4)
    ] + ["2026q1", "2026q2"]
    assert entry["refresh_when_files_added"] is True


def test_constraint_keeps_the_canonical_or_mane_transcript_and_its_columns(
    genomics, config, tmp_path
):
    table = tmp_path / "c.tsv"
    table.write_text(
        "gene\tgene_id\ttranscript\tcanonical\tmane_select\tlof.pLI\textra\n"
        "A\t1\tT1\ttrue\ttrue\t0.9\tx\n"
        "A\t1\tT2\tfalse\tfalse\t0.1\tx\n"
        "B\t2\tT3\tNA\ttrue\tNA\tx\n"
        "B\t2\tT4\ttrue\tNA\t0.5\tx\n",
        encoding="utf-8",
    )
    entry = _entry(config, "gnomad_constraint", "metrics")
    parse = genomics.build_parser(entry["parser"])
    batches, read = next(parse(table, "v4.1"))
    frame = batches["metrics"]
    assert list(frame["transcript"]) == ["T1", "T3", "T4"]
    assert list(frame["lof.pLI"]) == ["0.9", "NA", "0.5"]
    assert "extra" not in frame.columns
    assert read == 4


def test_tcga_site_codes_read_the_code_table_not_the_page_navigation(
    genomics, tmp_path
):
    page = tmp_path / "t.html"
    page.write_text(
        "<table><tr><td>Data Portal</td><td>Website</td></tr></table>"
        "<table><thead><tr><th>TSS Code</th><th>Source Site</th><th>Study Name</th>"
        "<th>BCR</th></tr></thead><tbody>"
        "<tr><td>01</td><td>IGC</td><td>Ovarian serous cystadenocarcinoma</td>"
        "<td>IGC</td></tr></tbody></table>",
        encoding="utf-8",
    )
    batches, read = next(genomics.parse_tcga_site_codes(page, ""))
    frame = batches["site_codes"]
    assert list(frame.columns) == ["tss_code", "study_name"]
    assert frame.iloc[0].tolist() == ["01", "Ovarian serous cystadenocarcinoma"]
    assert read == 1


def test_genome_chunks_keep_standard_contigs_with_a_flank_on_each_side(
    genomics, tmp_path, monkeypatch
):
    monkeypatch.setattr(genomics, "GENOME_CHUNK_BASES", 4)
    monkeypatch.setattr(genomics, "GENOME_FLANK", 2)
    path = tmp_path / "g.fa.gz"
    with gzip.open(path, "wt", encoding="ascii") as handle:
        handle.write(">chr1 a\nacgtac\ngt\n>chrUn_x\nAAAA\n>chrM\nTTTT\n")
    frames = [batch["chunk"] for batch, _ in genomics.parse_genome_chunks(path, "")]
    rows = genomics.pd.concat(frames)
    assert rows["contig"].tolist() == ["1", "1", "MT"]
    assert rows["chunk_start"].tolist() == [1, 5, 1]
    assert rows["sequence"].tolist() == ["NNACGTAC", "GTACGTNN", "NNTTTTNN"]


@pytest.mark.parametrize("length", [1, 4, 5, 8, 10, 23])
@pytest.mark.parametrize("width", [1, 3, 7, 50])
def test_streamed_genome_chunks_equal_the_cut_of_the_whole_contig(
    genomics, tmp_path, monkeypatch, length, width
):
    monkeypatch.setattr(genomics, "GENOME_CHUNK_BASES", 5)
    monkeypatch.setattr(genomics, "GENOME_FLANK", 3)
    monkeypatch.setattr(genomics, "GENOME_BATCH_CHUNKS", 2)
    bases = ("acgtn" * 10)[:length]
    lines = [bases[at : at + width] for at in range(0, length, width)]
    path = tmp_path / "g.fa.gz"
    with gzip.open(path, "wt", encoding="ascii") as handle:
        handle.write(">chr2 x\n" + "\n".join(lines) + "\n")
    frames = [batch["chunk"] for batch, _ in genomics.parse_genome_chunks(path, "")]
    padded = "NNN" + bases.upper() + "NNN"
    expected = [("2", at + 1, padded[at : at + 11]) for at in range(0, length, 5)]
    assert list(genomics.pd.concat(frames).itertuples(index=False, name=None)) == (
        expected
    )


def test_a_contig_chunker_holds_about_one_chunk_of_bases(genomics, monkeypatch):
    monkeypatch.setattr(genomics, "GENOME_CHUNK_BASES", 100)
    monkeypatch.setattr(genomics, "GENOME_FLANK", 10)
    chunker = genomics.ContigChunker("1")
    rows = []
    for _ in range(1000):
        rows += chunker.add("ACGTACGTAC\n")
        assert len(chunker.buffer) + chunker.pending <= 100 + 2 * 10 + 10
    rows += chunker.finish()
    assert len(rows) == 100
    assert all(len(sequence) == 120 for _, _, sequence in rows)


def test_genome_and_blosum_stages_are_staged_and_read_by_bronze(config):
    stages = {(s["source"], tuple(s["datasets"])): s for s in config["stages"]}
    assert stages[("genome_sequence", ("chunk",))]["compress"] is True
    assert stages[("blosum62", ("scores",))]["parser"] == "blosum"
    sources = genomics_bronze_sources()
    assert sources["genome_sequence"] == ["chunk"]
    assert sources["blosum62"] == ["scores"]


def test_blosum_text_becomes_rows_and_comments_are_dropped(genomics, tmp_path):
    path = tmp_path / "BLOSUM62"
    path.write_text("# comment\n   A  R\nA  4 -1\nR -1  5\n", encoding="ascii")
    batches, read = next(genomics.parse_blosum(path, ""))
    assert batches["scores"].values.tolist() == [
        ["A", "A", "4"],
        ["A", "R", "-1"],
        ["R", "A", "-1"],
        ["R", "R", "5"],
    ]
    assert read == 2


def test_eurostat_stage_is_a_commerce_csv_with_named_columns(
    genomics, config, tmp_path
):
    entry = _entry(config, "eurostat", "retail_trade")
    assert entry["ecosystem"] == "commerce"
    table = tmp_path / "e.csv"
    table.write_text(
        "DATAFLOW,LAST UPDATE,freq,indic_bt,nace_r2,s_adj,unit,geo,TIME_PERIOD,"
        "OBS_VALUE,OBS_FLAG,CONF_STATUS\n"
        "ESTAT:STS_TRTU_M(1.0),21/11/26 11:00:00,M,VOL_SLS,G47,CA,I21,DE,2024-01,"
        "103.4,p,\n",
        encoding="utf-8",
    )
    batches, _ = next(genomics.build_parser(entry["parser"])(table, "2018-01"))
    assert list(batches["retail_trade"].columns) == [
        "indic_bt",
        "nace_r2",
        "s_adj",
        "unit",
        "geo",
        "TIME_PERIOD",
        "OBS_VALUE",
        "OBS_FLAG",
    ]
    assert batches["retail_trade"].iloc[0]["OBS_VALUE"] == "103.4"


def test_vg250_stage_is_an_energy_zip_read_by_the_municipality_point_parser(
    genomics, config
):
    entry = _entry(config, "vg250", "municipality_point")
    assert entry["ecosystem"] == "energy"
    assert entry["files"][0]["url"].startswith("{bkg_vg250}/")
    assert genomics.build_parser(entry["parser"]) is genomics.parse_vg250_points


def _small_config():
    def stage(source, ecosystem, dataset):
        return {
            "source": source,
            "ecosystem": ecosystem,
            "datasets": [dataset],
            "files": [{"tag": "t", "url": "https://x/f", "file": "f"}],
            "parser": "csv",
        }

    return {
        "vars": {},
        "stages": [
            stage("a", "energy", "x"),
            stage("b", "energy", "y"),
            stage("c", "commerce", "z"),
        ],
    }


def _run_menu(genomics, monkeypatch, answers, recorded=()):
    config = _small_config()
    staged = []
    monkeypatch.setattr(genomics, "load_sources", lambda: config)
    monkeypatch.setattr(genomics, "recorded", lambda: set(recorded))
    monkeypatch.setattr(genomics, "recorded_tags", lambda source, datasets: {"t"})
    monkeypatch.setattr(
        genomics,
        "stage_entry",
        lambda entry, files: staged.append(entry["source"]) or True,
    )
    prompts = []
    replies = iter(answers)

    def ask(prompt):
        prompts.append(prompt)
        return next(replies)

    genomics.main(ask=ask)
    return staged, prompts


def test_menu_stages_the_chosen_sources_in_file_order_and_comes_back(
    genomics, monkeypatch
):
    staged, prompts = _run_menu(genomics, monkeypatch, ["1", "2,1", "2", "all", "4"])
    assert staged == ["a", "b", "c"]
    assert len(prompts) == 5


def test_menu_rejects_a_number_outside_the_list(genomics, monkeypatch):
    staged, _ = _run_menu(genomics, monkeypatch, ["9", "1", "3", "", "4"])
    assert staged == []


def test_menu_asks_before_a_staged_source_runs_again(genomics, monkeypatch):
    done = [("a", "x")]
    staged, prompts = _run_menu(
        genomics, monkeypatch, ["1", "1", "n", "1", "1", "y", "4"], recorded=done
    )
    assert staged == ["a"]
    assert prompts.count("a is staged. Stage it again? [y/N] ") == 2


@pytest.mark.parametrize(
    ("text", "count", "expected"),
    [
        ("2", 3, [2]),
        ("1,3", 3, [1, 3]),
        ("3,1,3", 3, [1, 3]),
        ("all", 3, [1, 2, 3]),
        ("0", 3, None),
        ("4", 3, None),
        ("x", 3, None),
        ("", 3, None),
        ("1,", 3, None),
    ],
)
def test_parse_choice(genomics, text, count, expected):
    assert genomics.parse_choice(text, count) == expected


def test_every_source_is_in_one_menu_page_and_agrees_with_the_governed_map(
    genomics, config
):
    import yaml

    mapped = {
        m["source_system"]: m["ecosystem"]
        for m in yaml.safe_load(
            (ROOT / "src/schemas/reference/source_ecosystem_map.yml").read_text(
                encoding="utf-8"
            )
        )["mappings"]
    }
    pages = {e: genomics.sources_of(config, e) for e in genomics.ECOSYSTEMS}
    listed = [source for sources in pages.values() for source in sources]
    assert len(listed) == len(set(listed))
    assert set(listed) == {e["source"] for e in config["stages"]}
    for ecosystem, sources in pages.items():
        for source in sources:
            assert mapped[source] == ecosystem, source
    assert {"dwd", "mastr", "smard", "honda_iot"} <= set(pages["energy"])
    assert {"ga4", "rees46", "eurostat"} <= set(pages["commerce"])


def test_stage_entry_passes_the_writer_and_fetch_options(genomics, config, monkeypatch):
    seen = {}
    monkeypatch.setattr(genomics, "stage", lambda *a, **k: seen.update(k) or True)
    entry = _entry(config, "ga4", "events")
    assert genomics.stage_entry(entry, [("t", "bigquery:p.d.t", "t.jsonl")])
    assert seen["jsonl"] is True
    assert seen["fetch"] is genomics.FETCHERS["bigquery"]
    seen.clear()
    genomics.stage_entry(
        next(e for e in config["stages"] if e["source"] == "mastr"), []
    )
    assert seen["compress"] is True
    assert seen["fetch"] is None


def test_stage_writes_json_lines_through_a_fetch_and_deletes_the_raw_file(
    genomics, monkeypatch, tmp_path
):
    common = sys.modules["_download_common"]
    monkeypatch.setattr(common, "DATA_RAW_DIR", tmp_path / "raw")
    monkeypatch.setattr(common, "DATA_STAGING_DIR", tmp_path / "staging")
    monkeypatch.setattr(common, "RELEASE_RECORD", tmp_path / "record.csv")

    def fetch(url, dest, timeout):
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_text("x", encoding="utf-8")
        return {"bytes": 1, "last_modified": ""}

    def parse(path, tag):
        yield {"events": [{"a": 1, "items": [{"b": 2}]}]}, 3

    assert genomics.stage(
        "src",
        ["events"],
        [("20210101", "bigquery:p.d.t", "t.jsonl")],
        parse,
        jsonl=True,
        fetch=fetch,
    )
    chunk = tmp_path / "staging" / "src" / "src_events_chunk_00001.jsonl"
    assert chunk.read_text(encoding="utf-8") == '{"a": 1, "items": [{"b": 2}]}\n'
    assert not (tmp_path / "raw" / "src" / "t.jsonl").exists()
    assert "src,events,20210101" in (tmp_path / "record.csv").read_text(
        encoding="utf-8"
    )


def test_html_table_rows_repeat_a_spanned_cell(genomics, tmp_path):
    page = tmp_path / "t.html"
    page.write_text(
        (
            "<table><tr><th>Gene</th><th>Condition</th></tr>"
            '<tr><td>BRCA1</td><td rowspan="2">HBOC</td></tr>'
            "<tr><td>BRCA2</td></tr></table>"
        ),
        encoding="utf-8",
    )
    assert genomics.html_table_rows(page) == [
        ["Gene", "Condition"],
        ["BRCA1", "HBOC"],
        ["BRCA2", "HBOC"],
    ]


def test_mmcif_confidence_reads_c_alpha_rows(genomics):
    text = (
        "loop_\n"
        "_atom_site.group_PDB\n"
        "_atom_site.label_atom_id\n"
        "_atom_site.label_comp_id\n"
        "_atom_site.label_seq_id\n"
        "_atom_site.B_iso_or_equiv\n"
        "ATOM N MET 1 50.1\n"
        "ATOM CA MET 1 51.2\n"
        "ATOM CA ALA 2 88.0\n"
        "#\n"
    )
    assert genomics.ca_confidence(text) == [("1", "MET", "51.2"), ("2", "ALA", "88.0")]


def test_gtf_structure_rows_keep_only_the_columns_silver_reads(genomics, tmp_path):
    attributes = 'gene_id "G1"; gene_name "ABC"; transcript_id "T1"; gene_type "x";'
    path = tmp_path / "annotation.gtf"
    path.write_text(
        f"chr1\tHAVANA\tgene\t10\t90\t.\t+\t.\t{attributes}\n"
        f"chr1\tHAVANA\texon\t10\t40\t.\t+\t.\t{attributes}\n",
        encoding="utf-8",
    )
    batches = list(genomics.parse_gtf(path, ""))
    frame = batches[0][0]["annotation"].set_index("feature")

    assert frame.loc["gene", "gene_name"] == "ABC"
    assert frame.loc["gene", "attributes"] == attributes
    assert frame.loc["exon", "transcript_id"] == "T1"
    assert frame.loc["exon", "start"] == "10"
    for column in ("source", "attributes", "gene_id", "gene_name", "gene_type"):
        assert frame[column].isna()["exon"], column


def test_a_zip_member_keeps_only_its_usecols_and_reads_quotes(genomics, tmp_path):
    path = tmp_path / "flat.zip"
    with zipfile.ZipFile(path, "w") as archive:
        archive.writestr(
            "conditions.txt",
            'id|nct_id|name|downcase_name\n1|NCT1|"Heart | Disease"|"heart | disease"\n',
        )
    parse = genomics.zipped(
        {"conditions": {"file": "conditions.txt", "usecols": ["nct_id", "name"]}},
        read={"sep": "|", "quoted": True},
    )
    batches = list(parse(path, ""))
    frame = batches[0][0]["conditions"]

    assert list(frame.columns) == ["nct_id", "name"]
    assert frame.loc[0, "name"] == "Heart | Disease"


# --- the memory guard ---------------------------------------------------------


def test_check_returns_current_rss_and_does_not_raise_under_threshold():
    monitor = PeakRSSMonitor(safety_threshold_bytes=10**12)  # ~1 TB, never crossed
    rss = monitor.check()
    assert rss > 0
    assert monitor.peak_rss_bytes >= rss


def test_check_raises_once_rss_crosses_the_safety_threshold():
    # threshold of 1 byte -- current process RSS is certain to exceed it
    monitor = PeakRSSMonitor(safety_threshold_bytes=1)
    with pytest.raises(MemoryLimitExceeded, match="exceeded safety threshold"):
        monitor.check()


def test_peak_rss_mb_tracks_the_observed_maximum_not_the_latest_sample():
    monitor = PeakRSSMonitor(safety_threshold_bytes=10**12)
    monitor.peak_rss_bytes = 500 * 1024 * 1024  # simulate an earlier, higher sample
    monitor.check()  # a real (lower) sample must not overwrite a higher peak
    assert monitor.peak_rss_mb >= 500


def test_default_threshold_is_below_the_documented_1gb_hard_limit():
    monitor = PeakRSSMonitor()
    assert monitor.safety_threshold_bytes < 1024 * 1024 * 1024


# --- the check of the names in a `%run` chain -----------------------------------

CHAIN_SCRIPT = ROOT / "scripts" / "utilities" / "check_run_chain_names.py"
NOTEBOOK_HEADER = "# Databricks notebook source\n"


@pytest.fixture(scope="module")
def checker():
    spec = importlib.util.spec_from_file_location("check_run_chain_names", CHAIN_SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def chain(tmp_path, checker, monkeypatch):
    """A fake repo: databricks/silver/_base.py, _layer.py (runs _base) and a
    notebook in databricks/silver/energy/ that runs _layer."""
    silver = tmp_path / "databricks" / "silver"
    (silver / "energy").mkdir(parents=True)
    (silver / "_base.py").write_text(NOTEBOOK_HEADER + "def helper():\n    return 1\n")
    (silver / "_layer.py").write_text(
        NOTEBOOK_HEADER + "# MAGIC %run ./_base\n\ndef layer():\n    return SOURCE\n"
    )
    monkeypatch.setattr(checker, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(checker, "NOTEBOOK_ROOT", tmp_path / "databricks")
    return silver


def _chain_notebook(silver: Path, body: str) -> Path:
    path = silver / "energy" / "01_notebook.py"
    path.write_text(
        NOTEBOOK_HEADER + "# MAGIC %run ../_layer\n\nSOURCE = 'dwd'\n" + body
    )
    return path


def test_the_chain_is_depth_first_and_each_library_once(checker, chain):
    notebook = _chain_notebook(chain, "")
    names = [path.name for path in checker.run_chain(notebook.resolve())]
    assert names == ["_base.py", "_layer.py"]


def test_the_offset_counts_the_library_lines(checker, chain):
    notebook = _chain_notebook(chain, "")
    text, offset = checker.joined_source(notebook.resolve())
    assert text.splitlines()[offset] == NOTEBOOK_HEADER.strip()


def test_a_changed_library_selects_the_notebooks_that_run_it(checker, chain):
    notebook = _chain_notebook(chain, "")
    assert checker.notebooks(["databricks/silver/_base.py"]) == [notebook]
    assert checker.notebooks(["databricks/gold/other.py"]) == []
    assert checker.notebooks(None) == [notebook]


@pytest.mark.skipif(shutil.which("ruff") is None, reason="ruff is not installed")
def test_an_undefined_name_is_reported_at_the_notebook_line(checker, chain):
    notebook = _chain_notebook(chain, "value = helper() + layer() + missing_name\n")
    found = checker.undefined_names(notebook)
    assert len(found) == 1
    assert found[0].startswith("databricks/silver/energy/01_notebook.py:5:")
    assert "missing_name" in found[0]


@pytest.mark.skipif(shutil.which("ruff") is None, reason="ruff is not installed")
def test_names_from_the_chain_and_late_bound_library_names_pass(checker, chain):
    notebook = _chain_notebook(chain, "value = helper() + layer()\n")
    assert checker.undefined_names(notebook) == []
