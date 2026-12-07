---
unit_id: rule.power_plant_list.bundesland_out_of_set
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
  approved_content_hash: 402d35ceaf16b03e7c7962da0a1fec9e3bba186b49b98150b1885f079a3405d6
---

# Rule: bundesland_out_of_set (power_plant_list)

**Expression:** Bundesland should be one of the 16 German states; 'Nordsee' (offshore) and 'None' also occur

**Severity:** warn
