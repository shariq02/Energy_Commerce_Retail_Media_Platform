---
unit_id: metric.purchase_session_share
kind: metric
ecosystem: commerce
source:
- path: src/schemas/mappings/analytics_rules.yml
  sha256: 1b04ebb5fb1cc6916ce60bccd0f6117cbe0a342cb4641b347d4781dee83298a0
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: 8d270dcc243b2d242523d0cdc2cbe5b0c60ebd1c2cf13a07173b7ef3a918aea0
---

# Metric: purchase_session_share

**Definition:** Share of the sessions of a day with at least one purchase event, by source.

**Grain:** source_system x local_date
