---
unit_id: metric.average_market_price
kind: metric
ecosystem: energy
source:
- path: src/schemas/mappings/analytics_rules.yml
  sha256: 21baafa3335e4c6f10884e9a098adc53b24e44d765cdbb7a4d2ac981610351b5
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: bd8c0e711e79abda01a028e696721ebef327f53d43107bbcbc7a8b2ed3ab368d
---

# Metric: average_market_price

**Definition:** Mean day-ahead electricity price per market area and day.

**Grain:** market_area_code x local_date x interval_seconds
