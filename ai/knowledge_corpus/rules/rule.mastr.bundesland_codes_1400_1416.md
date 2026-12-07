---
unit_id: rule.mastr.bundesland_codes_1400_1416
kind: rule
ecosystem: energy
source:
- path: src/schemas/contracts/mastr.yml
  sha256: 7915e7d082f08f934c209ddc600fee27251fb900b647d5ab1017ada013f8d04c
version: 1
last_updated: '2026-10-06'
approval:
  status: approved
  approver: mr.nobody
  approved_at: '2026-10-07'
  approved_version: 1
  approved_content_hash: 1878fd571c37e0af429b02ecafbdc7148a58f037c5f617abab528cf0d9a88881
---

# Rule: bundesland_codes_1400_1416 (mastr)

**Expression:** Bundesland codes 1400-1416 appear on einheiten_* rows but are not in katalogwerte category 'Land' -- likely Regierungsbezirk-level codes; document, do not drop

**Severity:** warn
