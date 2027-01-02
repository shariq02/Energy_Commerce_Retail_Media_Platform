# Model card: redispatch.event_energy

_model `gbt_lightgbm`, dataset `redispatch`, frozen version 55, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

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

## Data

- frame: 1012 rows, columns 37, rows by partition {'test': 1012}
- held-out read: partition test, frozen_delta_version 55, rows 1012, time_min 2020-01-01 00:00:00, time_max 2020-12-31 00:00:00, groups 362
- frame: 970 rows, columns 37, rows by partition {'validation': 970}

## Training

- model family: gbt_lightgbm; MLflow run `12333597653e4d1eb1e174438ee22ad5`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | zone_mean held-out |
|---|---|---|---|
| mae | 1.082 | 1.036 | 1.334 |
| mean_error | -0.1353 | -0.07855 | -0.4554 |
| mean_error_relative | -0.0158 | -0.009335 | -0.05318 |
| primary_change_relative | 0.04462 |  | 0.1289 |
| rmse | 1.4 | 1.339 | 1.612 |
| skill_mae | 0.1889 | 0.1235 |  |
| skill_primary | 0.1889 |  |  |
| skill_primary_ci_high | 0.2402 |  |  |
| skill_primary_ci_low | 0.1407 |  |  |
| skill_rmse | 0.1319 | 0.08544 |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `zone_mean`: validation 1.182, held-out 1.334 on `mae`
