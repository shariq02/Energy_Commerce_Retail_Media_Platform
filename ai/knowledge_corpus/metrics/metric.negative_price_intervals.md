---
unit_id: metric.negative_price_intervals
kind: metric
ecosystem: energy
source:
- path: src/schemas/mappings/analytics_rules.yml
  sha256: ce2196e4b39a1a63b7b8578f5f17c2716cbbb9c486cd1a2110c77fa3c455212a
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: 7243e0c806dda1ab2f32f4cf6db6910f621251dfdf537983dd2ff3eee839aaba
---

# Metric: negative_price_intervals

**Definition:** Number of day-ahead price windows below zero per market area and day.

**Grain:** market_area_code x local_date x interval_seconds
