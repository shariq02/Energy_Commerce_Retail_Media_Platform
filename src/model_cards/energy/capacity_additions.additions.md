# Model card: capacity_additions.additions

_model `poisson_gbt_lightgbm`, dataset `capacity_additions`, frozen version 149, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02, R10

## Purpose and task

- paradigm: supervised; task type: regression_count
- target: `target_capacity_added_mw`
- baseline fallback: `seasonal_mean`

## Intended use

- estimates the capacity in MW added per period
- target `target_capacity_added_mw`, dataset `capacity_additions`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 53 rows, columns 6, rows by partition {'test': 53}
- held-out read: partition test, frozen_delta_version 149, rows 53, time_min 2026-01-01 00:00:00, time_max 2026-06-01 00:00:00, groups 6
- frame: 48 rows, columns 6, rows by partition {'validation': 48}

## Training

- model family: poisson_gbt_lightgbm; MLflow run `9e8767528c224c778a21bc033bceefb4`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | poisson_gbt_lightgbm held-out | poisson_gbt_lightgbm validation | seasonal_mean held-out |
|---|---|---|---|
| mae | 123.8 | 178 | 126.3 |
| mean_error | -102.8 | -146.8 | -106.9 |
| mean_error_relative | -0.4131 | -0.4894 | -0.4295 |
| primary_change_relative | -0.3047 |  | -0.2951 |
| rmse | 204.7 | 317.7 | 205.2 |
| skill_mae | 0.01958 | 0.006073 |  |
| skill_primary | 0.01958 |  |  |
| skill_primary_ci_high | 0.05195 |  |  |
| skill_primary_ci_low | -0.004463 |  |  |
| skill_rmse | 0.002199 | 0.004794 |  |

## Flags

- skill interval includes zero: interval -0.004463 to 0.05195

## Conditions and known limits

- skill interval -0.004463 to 0.05195 includes zero

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `seasonal_mean`: validation 179.1, held-out 126.3 on `mae`
