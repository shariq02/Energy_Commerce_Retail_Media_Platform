---
unit_id: rule.mastr.deletion_logs_are_disjoint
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
  approved_content_hash: b85292ef37ea295e98ef13f0d2c4722c74717d5751f95c64a7f4738664ecfd4c
---

# Rule: deletion_logs_are_disjoint (mastr)

**Expression:** geloeschte_deaktivierte_einheiten / _marktakteure are DISJOINT from the live tables by design (match rate 0.0) -- join only to confirm an entity has departed; they are the survivorship record the live tables omit

**Severity:** block
