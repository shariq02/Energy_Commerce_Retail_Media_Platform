---
unit_id: rule.dwd.station_set
kind: rule
ecosystem: energy
source:
- path: src/schemas/contracts/dwd.yml
  sha256: 9cefcd0388be0ccae6fcac58f48078ad2ac9daabf39c354cfc1a22c0512822fe
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 7932d15d7d8210bb3a039880a48fc9eb6a1b61f36b537436c9eb737eecfda3e9
---

# Rule: station_set (dwd)

**Expression:** STATIONS_ID in the 28 curated numeric ids (scripts/download/sources.yml dwd_stations); a non-listed value is a parser artefact

**Severity:** block
