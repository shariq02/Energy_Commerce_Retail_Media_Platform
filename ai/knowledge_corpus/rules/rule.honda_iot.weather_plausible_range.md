---
unit_id: rule.honda_iot.weather_plausible_range
kind: rule
ecosystem: energy
source:
- path: src/schemas/contracts/honda_iot.yml
  sha256: 8886a0f42e0401e2314f6914cecd9187d04894ba1d7fb47b44b7930b5abd0b8d
version: 1
last_updated: '2026-10-06'
approval:
  status: approved
  approver: mr.nobody
  approved_at: '2026-10-07'
  approved_version: 1
  approved_content_hash: 90c836d6f475c5b5d484d639508ef92da2bc0142c6d7e9d3c059cf9420c2ec51
---

# Rule: weather_plausible_range (honda_iot)

**Expression:** Ta in [-40, 50] degC; Igm in [0, 1500] W/m2

**Severity:** warn
