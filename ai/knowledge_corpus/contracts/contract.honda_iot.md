---
unit_id: contract.honda_iot
kind: contract
ecosystem: energy
source:
- path: src/schemas/contracts/honda_iot.yml
  sha256: 8886a0f42e0401e2314f6914cecd9187d04894ba1d7fb47b44b7930b5abd0b8d
version: 2
last_updated: '2026-12-09'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-09'
  approved_version: 2
  approved_content_hash: c15fd990a4c1f0827b4bf706ebcdd11fefa50ce0ddecbc5745b4ed657a03a87a
---

# Contract: honda_iot

Single building site (Honda Research Institute Europe, Germany), sub-metered electricity / heating / cooling plus on-site weather, each series recorded at 1min / 15min / 1h resolution. Static one-time acquisition (reduced dataset).

Rule key_unique (honda_iot): expression (frequency, datetime_utc) unique in every table; severity block.

Rule frequency_domain (honda_iot): expression frequency in {1min, 15min, 1h}; severity block.

Rule weather_plausible_range (honda_iot): expression Ta in [-40, 50] degC; Igm in [0, 1500] W/m2; severity warn.

Rule energy_5sigma_spikes (honda_iot): expression 5-sigma value spikes present on several _p.total columns -- flag, keep raw; severity warn.

Rule p_w_1to1 (honda_iot): expression each metric's _p and _w tables join 1:1 on (frequency, datetime_utc); severity warn.
