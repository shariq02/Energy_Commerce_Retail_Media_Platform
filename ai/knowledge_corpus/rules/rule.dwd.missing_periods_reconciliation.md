---
unit_id: rule.dwd.missing_periods_reconciliation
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
  approved_content_hash: 86aa7bc6fc7807ffba4df56e76ecfbdb49f96ee258fcea3baaf234abebab150b
---

# Rule: missing_periods_reconciliation (dwd)

**Expression:** DWD-reported missing periods and observed -999/blank do not fully line up (6 station x parameter observed-without-report, 42 reported-without-observed) -- flag with a data-quality column, do NOT reconcile by deleting rows

**Severity:** warn
