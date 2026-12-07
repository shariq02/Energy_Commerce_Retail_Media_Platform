---
unit_id: rule.dwd.coordinate_quarantine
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
  approved_content_hash: 8ca6a9885feaf16cbe2097674f697fcc9a08add2fcd3cd6d715c4d2838e1ddb3
---

# Rule: coordinate_quarantine (dwd)

**Expression:** a station coordinate outside the Germany bounding box or at (0,0) is a quarantine class, not a silent NULL (0 observed in station_geography)

**Severity:** warn
