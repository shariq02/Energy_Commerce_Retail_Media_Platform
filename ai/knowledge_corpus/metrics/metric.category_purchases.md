---
unit_id: metric.category_purchases
kind: metric
ecosystem: commerce
source:
- path: src/schemas/mappings/analytics_rules.yml
  sha256: ac7d8dd3f9811104fc6ccfba51a74d69d0802c943d73828072d11c91e2097876
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: b8f92e3e223467306619e15ffaca54f6ae1ad49d6112ad9aa858c4f9c05f0981
---

# Metric: category_purchases

**Definition:** Daily REES46 purchase events, by product category.

**Grain:** category_l1 x category_l2 x local_date
