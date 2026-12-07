---
unit_id: model_card.redispatch.event_energy
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/redispatch.event_energy.md
  sha256: aed18512a486a964880e1f879682ada118a5c7f73b37ec1791dae332342fbcad
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 5bebeb055192383b71e75298c5a5a6514a08f47c4a6fa169f3277db90ce1dd76
---

# Model card: redispatch.event_energy

_model `gbt_lightgbm`, primary metric `mae` (lower is better)_

## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_log_event_energy_mwh`
- baseline fallback: `zone_mean`

## Intended use
- estimates the logarithm of the energy of a redispatch event in MWh
- target `target_log_event_energy_mwh`, dataset `redispatch`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- mae: gbt_lightgbm held-out 1.082; gbt_lightgbm validation 1.036; zone_mean held-out 1.334
- skill_primary: gbt_lightgbm held-out 0.1889
- skill_primary_ci_high: gbt_lightgbm held-out 0.2343
- skill_primary_ci_low: gbt_lightgbm held-out 0.1426

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `zone_mean`: validation 1.182, held-out 1.334 on `mae`
