---
unit_id: metric.ga4_sessions
kind: metric
ecosystem: commerce
source:
- path: src/schemas/mappings/analytics_rules.yml
  sha256: 219bade418d895d37c6c003daebe183a4d19c3d42944f24f13d8fcdb9e7f2616
version: 1
last_updated: '2026-10-06'
approval:
  status: approved
  approver: mr.nobody
  approved_at: '2026-10-07'
  approved_version: 1
  approved_content_hash: dcc668d359ed44507f3fc6a4671ab86647ee3157a4bca5a89e7a5ecdfd1d5aaa
---

# Metric: ga4_sessions

**Definition:** Daily GA4 session count, by country.

**Grain:** geo_country x local_date
