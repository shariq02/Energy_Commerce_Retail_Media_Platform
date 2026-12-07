---
unit_id: rule.mastr.genehmigung_orphans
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
  approved_content_hash: d3ae8b1a4fd3ba92db007e3982477069048ab570a937bedc4b6d7a19ad8172ff
---

# Rule: genehmigung_orphans (mastr)

**Expression:** 1871/37722 GenMastrNummer keys (5.0%) resolve to no live unit -- LEFT join + unmatched flag; treat the rate as a data-quality signal

**Severity:** warn
