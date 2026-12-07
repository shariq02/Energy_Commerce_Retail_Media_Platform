---
unit_id: rule.dwd.cloud_type_qn_defect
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
  approved_content_hash: a38eb147ea407583425e5c7efddd1433bb490e312e3e680223540c807de6ec29
---

# Rule: cloud_type_qn_defect (dwd)

**Expression:** dwd_cloud_type.QN_8 carries the literal '-999' as the flag value in ~128k rows -- not a valid quality level; quarantine those rows

**Severity:** block
