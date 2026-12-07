---
unit_id: rule.dwd.hourly_grid_not_dense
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
  approved_content_hash: 025228f1ff0841afcb1dd789061f98327b6180b43643813dcb47b08029ed2a24
---

# Rule: hourly_grid_not_dense (dwd)

**Expression:** per-station hourly coverage 38-100% -- gaps are real, no dense-grid / uniform-completeness assumption

**Severity:** warn
