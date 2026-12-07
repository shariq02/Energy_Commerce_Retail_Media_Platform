---
unit_id: rule.mastr.partial_scope_orphans_expected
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
  approved_content_hash: b1a27098a8b29383a5265a49a4eb561ee4a694b240d3e976de47c738f23226e4
---

# Rule: partial_scope_orphans_expected (mastr)

**Expression:** high orphan rates on ertuechtigungen.EegMastrNummer (55%) and einheiten_aenderung_netzbetreiberzuordnungen.EinheitMastrNummer (96%) are EXPECTED -- solar / storage object types are deferred from staging in this snapshot. Do NOT treat these as key mismatches.

**Severity:** info
