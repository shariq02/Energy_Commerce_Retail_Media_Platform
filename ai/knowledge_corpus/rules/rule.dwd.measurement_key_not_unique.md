---
unit_id: rule.dwd.measurement_key_not_unique
kind: rule
ecosystem: energy
source:
- path: src/schemas/contracts/dwd.yml
  sha256: 9cefcd0388be0ccae6fcac58f48078ad2ac9daabf39c354cfc1a22c0512822fe
version: 1
last_updated: '2026-10-06'
approval:
  status: approved
  approver: mr.nobody
  approved_at: '2026-10-07'
  approved_version: 1
  approved_content_hash: 6ecfda799cd3f70692442fbf56b6991270083086f33b68eb2c2bcadb2200839a
---

# Rule: measurement_key_not_unique (dwd)

**Expression:** (STATIONS_ID, MESS_DATUM) is NOT unique in any measurement table except dwd_solar; identical duplicate rows may be collapsed

**Severity:** warn
