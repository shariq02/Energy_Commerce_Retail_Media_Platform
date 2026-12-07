---
unit_id: rule.dwd.sentinels_to_null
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
  approved_content_hash: 46e36a41a04e950a3def25b56b98bc3eeea1d89fc800ed5708bb7f4dfecbe5d8
---

# Rule: sentinels_to_null (dwd)

**Expression:** -999 / -999.0 / -99.9 / '' in value columns are missing markers, never real values -- convert to NULL before any statistic

**Severity:** block
