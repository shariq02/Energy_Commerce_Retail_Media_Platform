---
unit_id: rule.power_plant_list.commissioning_before_decommissioning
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
  approved_content_hash: c9ab73c293399115262a63b4e4ec2d2eb055f7ed4ecc04fc2a31929d80865179
---

# Rule: commissioning_before_decommissioning (power_plant_list)

**Expression:** Jahr_Inbetriebnahme <= Jahr_Stilllegung where both present

**Severity:** warn
