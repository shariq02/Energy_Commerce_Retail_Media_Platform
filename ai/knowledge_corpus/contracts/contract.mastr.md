---
unit_id: contract.mastr
kind: contract
ecosystem: energy
source:
- path: src/schemas/contracts/mastr.yml
  sha256: 7915e7d082f08f934c209ddc600fee27251fb900b647d5ab1017ada013f8d04c
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 0d48b54e3871a47eb09b2f101f9a2bd87c02322a8812ef6e5f9d2a89123af2f5
---

# Contract: mastr

The Bundesnetzagentur Marktstammdatenregister -- the complete legal register of the German electricity (and gas) market: every generation unit, its EEG / KWK support and its authorisation, the market actors, the grid connection topology, and MaStR's own change history and code catalogs. A single Gesamtdatenexport snapshot. Static one-time acquisition, public download, no auth. The solar, storage and gas object types were staged in a second pass from the same export (the 'partial-scope' orphan rates below were measured before that pass).
