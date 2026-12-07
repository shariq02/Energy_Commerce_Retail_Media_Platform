---
unit_id: glossary.grid_and_market_terms
kind: glossary
ecosystem: energy
source: []
version: 1
last_updated: '2026-10-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-10-07'
  approved_version: 1
  approved_content_hash: 6f8d5c35490c5a5d08a68f04d641b2ae223efcee337012f0044eedb419dac5d7
---

# Glossary: grid control areas and market zones

TSO and control area names: `fifty_hertz`, `amprion`, `tennet_de` and `transnetbw`. Redispatch can also name a foreign TSO, such as `pse_poland`.

The DE-LU bidding zone is a separate value. It is not a control area.

Two kinds of geography stay separate. Administrative geography is `dim_geography`: nation, Bundesland, Regierungsbezirk, Kreis and Gemeinde, keyed by AGS or ARS. Market geography names a market area: the bidding zone or a control area.

A market zone or control area is a regulatory construct. It is never forced into the administrative hierarchy. One row may carry both an administrative and a market attribution.
