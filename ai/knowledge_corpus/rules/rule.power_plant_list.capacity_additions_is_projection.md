---
unit_id: rule.power_plant_list.capacity_additions_is_projection
kind: rule
ecosystem: energy
source:
- path: src/schemas/contracts/power_plant_list.yml
  sha256: 000d584f279640d072ef5fd6a15b01ed65689f71174f27075ef1a5f2e6ad1031
version: 1
last_updated: '2026-10-06'
approval:
  status: approved
  approver: mr.nobody
  approved_at: '2026-10-07'
  approved_version: 1
  approved_content_hash: 30405fc43856b0f2108215fa0610f9a3e5c1aaee23b7a5066304be30b9af8100
---

# Rule: capacity_additions_is_projection (power_plant_list)

**Expression:** power_plant_capacity_additions rows are revised projections -- model as a Silver planning/forecast fact, never merged into current-state plant attributes

**Severity:** block
