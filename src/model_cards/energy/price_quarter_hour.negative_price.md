# Model card: price_quarter_hour.negative_price

_model `gbt_lightgbm`, dataset `price_quarter_hour`, frozen version 37, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_negative_price`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a quarter-hour has a negative electricity price
- target `target_is_negative_price`, dataset `price_quarter_hour`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 30336 rows, columns 44, rows by partition {'test': 30336}
- held-out read: partition test, frozen_delta_version 37, rows 30336, time_min 2026-01-01 00:00:00, time_max 2026-11-12 00:00:00, groups 316
- frame: 17476 rows, columns 44, rows by partition {'validation': 17476}

## Training

- model family: gbt_lightgbm; MLflow run `bfad920da6e94331a28fc24ed4a79a30`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.06131 | 0.04252 | 0.06131 |
| calibration_error | 0.03779 | 0.0303 | 0.01381 |
| log_loss | 0.1827 | 0.1453 | 0.232 |
| pr_auc | 0.6788 | 0.5987 | 0.06131 |
| pr_auc_lift | 11.07 | 14.08 | 1 |
| primary_change_relative | -0.1337 |  | -0.4421 |
| skill_primary | 0.6175 |  |  |
| skill_primary_ci_high | 0.7466 |  |  |
| skill_primary_ci_low | 0.4458 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.04252, held-out 0.06131 on `pr_auc`
