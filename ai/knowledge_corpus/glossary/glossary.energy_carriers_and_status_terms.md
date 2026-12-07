---
unit_id: glossary.energy_carriers_and_status_terms
kind: glossary
ecosystem: energy
source: []
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: e6d0d58dbc2c85c3d322229591832db1d0f0b5e35091ea5b72bbe3e40f63b95d
---

# Glossary: energy carriers and operating status

Sources spell one carrier in different ways. A value becomes a token, and a list of synonyms maps the token to one `energy_carrier_key`. For example `photovoltaic` and `solar` map to `solar_radiation`, `hydro` maps to `hydropower`, and `onshore_wind` maps to `wind_onshore`.

Frequent carrier keys: `wind_onshore`, `wind_offshore`, `solar_radiation`, `hydropower`, `pumped_storage`, `biomass`, `natural_gas`, `hard_coal`, `lignite`, `nuclear`, `battery_storage`, `waste`, `heat`, `other_renewable`, `other_conventional`.

The redispatch primary energy type has only three coarse values: `conventional`, `renewable` and `other`. They are not single carriers.

MaStR operating status codes decode to `planned`, `in_operation`, `temporarily_shut_down` and `permanently_shut_down`. The power plant list has its own status values, for example `in_operation`, `provisionally_decommissioned`, and values for permanent decommissioning, grid reserve and capacity reserve that name their legal basis.
