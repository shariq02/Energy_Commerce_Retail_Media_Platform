---
unit_id: model_card.honda_forecast.increment
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/honda_forecast.increment.md
  sha256: 47cca7651f6ae3674a3a6f6563806a2a4962f24e02cc56d954ec4bcfc43ff5cc
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: c919a833b9b597da18778400fd706f2c099d8827a46a4e395cd9fc0c8729ab70
---

# Model card: honda_forecast.increment

_model `gbt_lightgbm`, primary metric `mae` (lower is better)_

## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02, R07, R11

## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_increment`
- baseline fallback: `persistence`

## Intended use
- estimates the next energy increment of a Honda site channel
- target `target_increment`, dataset `honda_forecast`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- mae: gbt_lightgbm held-out 20.45; gbt_lightgbm validation 17.94; persistence held-out 23.28
- skill_primary: gbt_lightgbm held-out 0.1217
- skill_primary_ci_high: gbt_lightgbm held-out 0.1404
- skill_primary_ci_low: gbt_lightgbm held-out -0.02056

## Flags
- skill interval includes zero: interval -0.02056 to 0.1404

## Conditions and known limits
- skill interval -0.02056 to 0.1404 includes zero
- segments not approved: electricity_combined_heat_and_power
- segments with positive skill but no uncertainty interval, conditional until an interval is recorded: electricity_solar_photovoltaic (0.0424), electricity_total (0.216)

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `persistence`: validation 20.3, held-out 23.28 on `mae`
