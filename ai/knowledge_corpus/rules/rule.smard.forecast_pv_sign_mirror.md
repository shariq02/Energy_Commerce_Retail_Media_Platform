---
unit_id: rule.smard.forecast_pv_sign_mirror
kind: rule
ecosystem: energy
source:
- path: src/schemas/contracts/smard.yml
  sha256: 16ab9e90e5cc1480c3fd00cb7c4028ebf1a1cec40853586071498718f9219ea4
version: 1
last_updated: '2026-10-06'
approval:
  status: approved
  approver: mr.nobody
  approved_at: '2026-10-07'
  approved_version: 1
  approved_content_hash: 044b16a42d12b32379bb7884ebd9eb065e4e1fcb558d729da83db72fbb109b5d
---

# Rule: forecast_pv_sign_mirror (smard)

**Expression:** metric='forecast_generation_photovoltaic' is an EXACT -1x mirror of metric='forecast_generation_wind_and_photovoltaic' (observed range -1,271,058 .. -66,771; every other forecast metric is positive)

**Severity:** block
