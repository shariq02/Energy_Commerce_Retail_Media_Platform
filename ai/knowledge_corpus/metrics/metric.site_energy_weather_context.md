---
unit_id: metric.site_energy_weather_context
kind: metric
ecosystem: energy
source:
- path: src/schemas/mappings/analytics_rules.yml
  sha256: 94ba45b1c43ec023d505f1862d9852d128677ddc1e60f9a07f0b19d0a14b070a
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: fb6efb7f646b430f0d961a6e85f54efaaa1811d7443c5daff0edda7b3aa12996
---

# Metric: site_energy_weather_context

**Definition:** Site daily energy paired with that site's own mean air temperature.

**Grain:** location_key x local_date x subsystem x channel x resolution_seconds
