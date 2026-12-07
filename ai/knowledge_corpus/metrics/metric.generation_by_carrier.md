---
unit_id: metric.generation_by_carrier
kind: metric
ecosystem: energy
source:
- path: src/schemas/mappings/analytics_rules.yml
  sha256: b6ee68769c5ac0e5852816b36052198e475cbd31b4c002cf10630b2012b72872
version: 1
last_updated: '2026-10-06'
approval:
  status: approved
  approver: mr.nobody
  approved_at: '2026-10-07'
  approved_version: 1
  approved_content_hash: adae0835cd6726c485cdd2515ab9361b5e29abcd6139bc1b4080cde25cdfdc40
---

# Metric: generation_by_carrier

**Definition:** Electricity generation, by resolved energy carrier, per market area and day.

**Grain:** market_area_code x local_date x carrier_key
