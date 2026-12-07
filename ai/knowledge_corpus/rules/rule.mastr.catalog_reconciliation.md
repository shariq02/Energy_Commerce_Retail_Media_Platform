---
unit_id: rule.mastr.catalog_reconciliation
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
  approved_content_hash: 96380470ddfbd293422119174893114829a6f9f25dbff6343fd06a45a3da4fc8
---

# Rule: catalog_reconciliation (mastr)

**Expression:** every coded column must reconcile against mastr_katalogwerte -- scoped to a category where the column name matches a mastr_katalogkategorien.Name, global value-id membership otherwise. Unknown code = quarantine class.

**Severity:** block
