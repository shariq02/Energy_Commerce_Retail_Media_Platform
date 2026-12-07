---
unit_id: metric.price_volatility
kind: metric
ecosystem: energy
source:
- path: src/schemas/mappings/analytics_rules.yml
  sha256: a1a5fa1661f55e806e3a2c07612031f187ff9a80f3deed06756213f3f94387fc
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: d657cbfd13398e3177842e32e6a10631399314833ba72908a27b82599d4ae530
---

# Metric: price_volatility

**Definition:** Within-day dispersion of the day-ahead price.

**Grain:** market_area_code x local_date x interval_seconds
