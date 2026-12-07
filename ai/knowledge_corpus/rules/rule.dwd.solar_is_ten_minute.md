---
unit_id: rule.dwd.solar_is_ten_minute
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
  approved_content_hash: 5139f36d7aa7b1e14da69d15eef4fa2546858278aa62db7107ccaaa3c5372276
---

# Rule: solar_is_ten_minute (dwd)

**Expression:** dwd_solar is a 10-minute series with a unique key and its own MESS_DATUM format (yyyyMMddHH:mm) plus MESS_DATUM_WOZ true-local-time -- do not resample to hourly implicitly

**Severity:** warn
