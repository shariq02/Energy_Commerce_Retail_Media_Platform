---
unit_id: rule.dwd.mess_datum_double_suffix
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
  approved_content_hash: 86267ecc20099ef3936017b622f1db162aae34fb6eaddb249377fe046cae047e
---

# Rule: mess_datum_double_suffix (dwd)

**Expression:** MESS_DATUM may carry a trailing '.0' from a double-inferred column -- strip before parsing yyyyMMddHH

**Severity:** block
