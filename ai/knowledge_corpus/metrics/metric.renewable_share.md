---
unit_id: metric.renewable_share
kind: metric
ecosystem: energy
source:
- path: src/schemas/mappings/analytics_rules.yml
  sha256: 05f5a0ffe6d08e22c1e677746944ac0728b1ea9eb6957505f9189195211179d0
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: 06fe9f1df4f41618d139907e20b3c19862c7d0da42fd8568f0be18a250d008ca
---

# Metric: renewable_share

**Definition:** Share of renewable carriers in the generation of the priced windows of a day.

**Grain:** market_area_code x local_date x interval_seconds
