---
unit_id: metric.grid_intervention_energy
kind: metric
ecosystem: energy
source:
- path: src/schemas/mappings/analytics_rules.yml
  sha256: 49741646f54a2de79a8b0e49924680f9b3aa4cf5a6fcf37ace5bac58a49f0a39
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: 5738753c8e4d7f3f1571fc063e27b686f9a4c6dff7d9e62cc5cbde25ac9e4a33
---

# Metric: grid_intervention_energy

**Definition:** Energy of the grid interventions per instructing operator and day.

**Grain:** instructing_market_area_code x local_date x direction x reason
