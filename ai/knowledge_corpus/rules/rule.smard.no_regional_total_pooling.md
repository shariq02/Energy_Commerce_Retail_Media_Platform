---
unit_id: rule.smard.no_regional_total_pooling
kind: rule
ecosystem: energy
source:
- path: src/schemas/contracts/smard.yml
  sha256: 16ab9e90e5cc1480c3fd00cb7c4028ebf1a1cec40853586071498718f9219ea4
version: 1
last_updated: '2026-10-06'
approval:
  status: approved
  approver: mr.nobody
  approved_at: '2026-10-07'
  approved_version: 1
  approved_content_hash: a7797b9683c05261a8c50a519fed5dd1ab70abe1e433705de1f03008f0093fdd
---

# Rule: no_regional_total_pooling (smard)

**Expression:** a metric's regional (control-area) rows must not be pooled with its DE-LU total, nor its day resolution with its quarterhour resolution -- same quantity, different aggregation

**Severity:** block
