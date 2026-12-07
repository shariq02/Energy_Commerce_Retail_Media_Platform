---
unit_id: metric.forecast_mean_absolute_error
kind: metric
ecosystem: energy
source:
- path: src/schemas/mappings/analytics_rules.yml
  sha256: 00c98d240c6193575a62b956f925137c12acf11e10fa70bbc3acfd79e6e816dc
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: 9ebc43885be7f6dff3b4773a5f5cda18d87973f322cee6b07af19641f6ffc6f8
---

# Metric: forecast_mean_absolute_error

**Definition:** Mean absolute difference between a forecast and its actual per day.

**Grain:** source_system x market_area_code x local_date x forecast_scope x interval_seconds
