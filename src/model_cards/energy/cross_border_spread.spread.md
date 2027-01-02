# Model card: cross_border_spread.spread

_model `gbt_lightgbm`, dataset `cross_border_spread`, frozen version 25, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_spread_eur_per_mwh`
- baseline fallback: `seasonal_naive`

## Intended use

- estimates the day-ahead price spread to a neighbouring market in EUR per MWh
- target `target_spread_eur_per_mwh`, dataset `cross_border_spread`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 3692 rows, columns 23, rows by partition {'test': 3692}
- held-out read: partition test, frozen_delta_version 25, rows 3692, time_min 2026-01-01 00:00:00, time_max 2026-10-12 00:00:00, groups 284
- frame: 2366 rows, columns 23, rows by partition {'validation': 2366}

## Training

- model family: gbt_lightgbm; MLflow run `17c7cc140e9540efb34106ffeb57772a`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | seasonal_naive held-out |
|---|---|---|---|
| mae | 13.74 | 12.19 | 17.96 |
| mean_error | 0.4132 | -0.2277 | 0.3374 |
| mean_error_relative | 0.02505 | -0.01405 | 0.02045 |
| primary_change_relative | 0.1273 |  | 0.1081 |
| rmse | 20.77 | 18.29 | 28.04 |
| skill_mae | 0.2349 | 0.2479 |  |
| skill_primary | 0.2349 |  |  |
| skill_primary_ci_high | 0.2542 |  |  |
| skill_primary_ci_low | 0.2096 |  |  |
| skill_rmse | 0.2591 | 0.2545 |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `seasonal_naive`: validation 16.2, held-out 17.96 on `mae`
