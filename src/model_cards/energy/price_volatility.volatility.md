# Model card: price_volatility.volatility

_model `ridge`, dataset `price_volatility`, frozen version 123, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02, R10

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_price_volatility_next_7d`
- baseline fallback: `persistence`

## Intended use

- estimates the price volatility of the next seven days
- target `target_price_volatility_next_7d`, dataset `price_volatility`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 309 rows, columns 91, rows by partition {'test': 309}
- held-out read: partition test, frozen_delta_version 123, rows 309, time_min 2026-01-01 00:00:00, time_max 2026-11-05 00:00:00, groups 309
- frame: 177 rows, columns 91, rows by partition {'validation': 177}

## Training

- model family: ridge; MLflow run `516aaa9a67ad402697eef6cd3b43602a`
- parameters: {'row_fraction': 1.0, 'alpha': 100.0}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | ridge held-out | ridge validation | persistence held-out |
|---|---|---|---|
| mae | 12.25 | 11.34 | 13.13 |
| mean_error | 5.275 | 6.1 | 0.05237 |
| mean_error_relative | 0.1525 | 0.23 | 0.001514 |
| primary_change_relative | 0.08043 |  | 0.1155 |
| rmse | 14.86 | 13.44 | 17.57 |
| skill_mae | 0.06677 | 0.03649 |  |
| skill_primary | 0.06677 |  |  |
| skill_primary_ci_high | 0.2335 |  |  |
| skill_primary_ci_low | -0.2359 |  |  |
| skill_rmse | 0.1541 | 0.1086 |  |

## Flags

- skill interval includes zero: interval -0.2359 to 0.2335

## Conditions and known limits

- skill interval -0.2359 to 0.2335 includes zero

## Disclosures

- the held-out partition was read in at least 4 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `persistence`: validation 11.77, held-out 13.13 on `mae`
