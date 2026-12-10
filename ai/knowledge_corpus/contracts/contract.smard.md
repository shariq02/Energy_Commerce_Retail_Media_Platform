---
unit_id: contract.smard
kind: contract
ecosystem: energy
source:
- path: src/schemas/contracts/smard.yml
  sha256: 16ab9e90e5cc1480c3fd00cb7c4028ebf1a1cec40853586071498718f9219ea4
version: 2
last_updated: '2026-12-09'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-09'
  approved_version: 2
  approved_content_hash: fca2b0d80c903d7191d00de393e021477a69e8a3cce65e608556cc068ca18bd0
---

# Contract: smard

Bundesnetzagentur SMARD open electricity-market data -- day-ahead prices, realised generation by fuel, load / consumption, residual load, and transmission-system-operator forecasts, in long format (one metric per row). Covers the DE-LU bidding zone plus the four control areas (50Hertz, Amprion, TenneT, TransnetBW) for the metrics SMARD breaks down regionally, at daily and quarter-hourly resolution. Static one-time acquisition, public API, no auth.

Rule key_unique (smard): expression grain key (metric, filter_id, region, resolution, timestamp_utc) is unique; severity block.

Rule value_null_rate (smard): expression null(value) / count(*) <= 0.03; severity warn.

Rule forecast_pv_sign_mirror (smard): expression metric='forecast_generation_photovoltaic' is an EXACT -1x mirror of metric='forecast_generation_wind_and_photovoltaic' (observed range -1,271,058 .. -66,771; every other forecast metric is positive) ; severity block.

Rule generation_non_negative (smard): expression value >= 0 where metric like 'generation_%' or metric = 'total_power_consumption'; severity block.

Rule residual_load_may_be_negative (smard): expression value may be < 0 where metric = 'residual_load' (load minus renewables can be negative); severity info.

Rule price_may_be_negative (smard): expression value may be < 0 where metric = 'day_ahead_prices' (negative prices are a real market outcome); severity info.

Rule forecast_metrics_are_forecasts (smard): expression the 6 forecast_generation_* metrics are published BEFORE their target time -- pairing a forecast with its realised counterpart must respect each series' own availability time, and a later-vintage forecast for the same target timestamp is leakage ; severity warn.

Rule additive_identity_not_clean (smard): expression the published generation / load series are NOT a clean additive set -- residual_load cannot be reconstructed from the other series without an extra term / vintage reconciliation ; severity warn.

Rule metric_filter_id_consistent (smard): expression each metric maps to exactly one filter_id and vice versa; severity block.

Rule no_regional_total_pooling (smard): expression a metric's regional (control-area) rows must not be pooled with its DE-LU total, nor its day resolution with its quarterhour resolution -- same quantity, different aggregation ; severity block.
