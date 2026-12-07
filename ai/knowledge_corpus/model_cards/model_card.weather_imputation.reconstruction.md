---
unit_id: model_card.weather_imputation.reconstruction
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/weather_imputation.reconstruction.md
  sha256: e6c8ec7782827d084a408461643c35b0fe735baf958d328def7cbcc40accc3d6
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: c33f8690c6af32293079783734b2399da8d068bf967bd34f1fb1db4d3d720227
---

# Model card: weather_imputation.reconstruction

_model `gbt_cross_variable_lightgbm`, primary metric `skill_mae_mean` (higher is better)_

## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R07, R11

## Purpose and task
- paradigm: self_supervised; task type: reconstruction
- target: `masked_value`
- baseline fallback: `causal_baseline`

## Intended use
- fills missing weather values, per weather variable
- target `masked_value`, dataset `weather_imputation`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- skill_mae_mean: gbt_cross_variable_lightgbm held-out 0.4362; gbt_cross_variable_lightgbm validation 0.4387; causal_baseline held-out 0
- skill_primary: gbt_cross_variable_lightgbm held-out 0.4362
- skill_primary_ci_high: gbt_cross_variable_lightgbm held-out 0.4533
- skill_primary_ci_low: gbt_cross_variable_lightgbm held-out 0.4171

## Flags
- none

## Conditions and known limits
- segments not approved: wind_direction
- segments with positive skill but no uncertainty interval, conditional until an interval is recorded: air_temperature (0.993), cloud_cover (0.119), dew_point_temperature (0.989), pressure_sea_level (0.299), pressure_station (0.123), relative_humidity (0.543), soil_temperature (0.7), visibility (0.404), wind_speed (0.206)

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `causal_baseline`: validation 0, held-out 0 on `skill_mae_mean`
