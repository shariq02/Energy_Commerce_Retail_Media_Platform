---
unit_id: rule.power_plant_list.german_comma_decimal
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
  approved_content_hash: 508adc79f04cb5c9de6870cc34698e602582116618ecdb0c4d1a82e706eb3590
---

# Rule: german_comma_decimal (power_plant_list)

**Expression:** every numeric column uses ',' as the decimal separator -- cast explicitly, quarantine parse failures

**Severity:** block
