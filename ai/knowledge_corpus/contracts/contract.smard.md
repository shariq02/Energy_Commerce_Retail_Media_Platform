---
unit_id: contract.smard
kind: contract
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
  approved_content_hash: 6eee404079248f9f4e531f8ce9677e0bbdf0e76dc91960dbc551fd458e66dcd1
---

# Contract: smard

Bundesnetzagentur SMARD open electricity-market data -- day-ahead prices, realised generation by fuel, load / consumption, residual load, and transmission-system-operator forecasts, in long format (one metric per row). Covers the DE-LU bidding zone plus the four control areas (50Hertz, Amprion, TenneT, TransnetBW) for the metrics SMARD breaks down regionally, at daily and quarter-hourly resolution. Static one-time acquisition, public API, no auth.
