---
unit_id: contract.dwd
kind: contract
ecosystem: energy
source:
- path: src/schemas/contracts/dwd.yml
  sha256: 9cefcd0388be0ccae6fcac58f48078ad2ac9daabf39c354cfc1a22c0512822fe
version: 2
last_updated: '2026-12-09'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-09'
  approved_version: 2
  approved_content_hash: e870ce6b1e51dd57f80dea94a9879681e0cf69ee0c8bcf1ce1c2f33b9fa0f186
---

# Contract: dwd

Deutscher Wetterdienst open hourly climate observations for a 28-station Germany-wide stratified network (population centres, climate regimes, energy / agriculture relevance, historical continuity), plus station / device / parameter metadata and a reported-missing-periods table. Static one-time acquisition from the DWD open-data server, no auth. Multi-decade archives -- the oldest measurement rows start 1893.

Rule measurement_key_not_unique (dwd): expression (STATIONS_ID, MESS_DATUM) is NOT unique in any measurement table except dwd_solar; identical duplicate rows may be collapsed; severity warn.

Rule conflicting_dup_keys (dwd): expression conflicting (STATIONS_ID, MESS_DATUM) duplicate groups exist in dwd_cloudiness (6), dwd_cloud_type (6), dwd_soil_temperature (7284) and dwd_wind (20783) -- a deterministic conflict-resolution rule is required before counting or splitting ; severity block.

Rule sentinels_to_null (dwd): expression -999 / -999.0 / -99.9 / '' in value columns are missing markers, never real values -- convert to NULL before any statistic; severity block.

Rule cloud_type_qn_defect (dwd): expression dwd_cloud_type.QN_8 carries the literal '-999' as the flag value in ~128k rows -- not a valid quality level; quarantine those rows; severity block.

Rule hourly_grid_not_dense (dwd): expression per-station hourly coverage 38-100% -- gaps are real, no dense-grid / uniform-completeness assumption; severity warn.

Rule station_set (dwd): expression STATIONS_ID in the 28 curated numeric ids (scripts/download/sources.yml dwd_stations); a non-listed value is a parser artefact; severity block.

Rule metadata_trailer_and_header_rows (dwd): expression dwd_station_name_history, dwd_device_instrument and dwd_parameter_unit carry parser-trailer rows ('generiert: ... Deutscher Wetterdienst'), and station_name_history additionally carries a spurious 'Stations_ID' header row and parameter_unit a 'Legende:' row. NB02 detects these; the DWD parser (scripts/ingestion/_energy_commerce_formats.py) does not yet strip them. ; severity block.

Rule mess_datum_double_suffix (dwd): expression MESS_DATUM may carry a trailing '.0' from a double-inferred column -- strip before parsing yyyyMMddHH; severity block.

Rule solar_is_ten_minute (dwd): expression dwd_solar is a 10-minute series with a unique key and its own MESS_DATUM format (yyyyMMddHH:mm) plus MESS_DATUM_WOZ true-local-time -- do not resample to hourly implicitly; severity warn.

Rule missing_periods_format (dwd): expression dwd_missing_value_periods.Von_Datum / Bis_Datum use 'dd.mm.yyyy-HH:MM', a different format from the measurement MESS_DATUM -- parse explicitly before any temporal comparison; severity block.

Rule missing_periods_reconciliation (dwd): expression DWD-reported missing periods and observed -999/blank do not fully line up (6 station x parameter observed-without-report, 42 reported-without-observed) -- flag with a data-quality column, do NOT reconcile by deleting rows ; severity warn.

Rule station_geography_time_varying (dwd): expression some stations have multiple geography rows (relocations > 5 km for 10 stations) -- join measurement rows on the von/bis validity window, not STATIONS_ID alone; severity block.

Rule coordinate_quarantine (dwd): expression a station coordinate outside the Germany bounding box or at (0,0) is a quarantine class, not a silent NULL (0 observed in station_geography); severity warn.

Rule qn_regime_dependent (dwd): expression QN vocabulary changed across decades -- decode QN against the scheme valid for the record's era, never use QN as a physical feature; severity warn.
