---
unit_id: metric.review_queue_variant_count
kind: metric
ecosystem: genomics
source:
- path: src/schemas/mappings/analytics_rules.yml
  sha256: 14f041e9b70e0d233ed01d63f690da50c984ecb47fb677c58cfbf9d9e1f9a739
version: 1
last_updated: '2026-12-09'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-09'
  approved_version: 1
  approved_content_hash: e496cf0d9c9b63b9cb8a73ed192a5f4bd4fd21a8f15c6060b60658a78e1dce5c
---

# Metric: review_queue_variant_count

**Definition:** Number of variants in the review queue, by significance label and quality tier.

**Grain:** one row per variant
