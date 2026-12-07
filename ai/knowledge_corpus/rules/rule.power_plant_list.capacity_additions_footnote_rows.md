---
unit_id: rule.power_plant_list.capacity_additions_footnote_rows
kind: rule
ecosystem: energy
source:
- path: src/schemas/contracts/power_plant_list.yml
  sha256: 000d584f279640d072ef5fd6a15b01ed65689f71174f27075ef1a5f2e6ad1031
version: 1
last_updated: '2026-10-06'
approval:
  status: approved
  approver: mr.nobody
  approved_at: '2026-10-07'
  approved_version: 1
  approved_content_hash: 683b7d0cb81640995ef9d0621f9786f5314d758f1e7d5b6f425712d448925f9c
---

# Rule: capacity_additions_footnote_rows (power_plant_list)

**Expression:** power_plant_capacity_additions.energietraeger contains section headers, sub-total labels ('Insgesamt', 'davon aus 1. Ausschreibungsrunde') and multi-sentence legal footnote text ('(1) Es ist zu beachten, dass ...', '[2] Der zustaendige Uebertragungsnetzbetreiber ...') ingested as data rows, mixed with the ~5 real carrier values (Erdgas, Braunkohle, Batteriespeicher, Pumpspeicher, Abfall, ...)

**Severity:** block
