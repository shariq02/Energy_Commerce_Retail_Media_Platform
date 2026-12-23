---
unit_id: metric.classification_change_count
kind: metric
ecosystem: genomics
source:
- path: src/schemas/mappings/analytics_rules.yml
  sha256: 353ebfde7c679fc2b971d46eee0aa1891b6f2855c3b343c2db607258b5df1717
version: 1
last_updated: '2026-12-09'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-09'
  approved_version: 1
  approved_content_hash: c28b4d55269cf1919339934bb1f12bb116b1d673b32292ce1a4e67c458272e74
---

# Metric: classification_change_count

**Definition:** Number of changes of a variant classification, by type, old class and new class.

**Grain:** classification_type x previous_clinical_significance_simple x clinical_significance_simple
