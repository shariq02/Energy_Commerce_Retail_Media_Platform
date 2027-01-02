# Model card: price_spike.spike

_model `gbt_lightgbm`, dataset `price_spike`, frozen version 123, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_price_spike`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that the day-ahead price is above 1.5 times the median of the previous 90 days
- target `target_is_price_spike`, dataset `price_spike`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 316 rows, columns 56, rows by partition {'test': 316}
- held-out read: partition test, frozen_delta_version 123, rows 316, time_min 2026-01-01 00:00:00, time_max 2026-11-12 00:00:00, groups 316
- frame: 182 rows, columns 56, rows by partition {'validation': 182}

## Training

- model family: gbt_lightgbm; MLflow run `4de8f026477e45348e92e239740d74a3`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.1234 | 0.08242 | 0.1234 |
| calibration_error | 0.09328 | 0.04759 | 0.02987 |
| log_loss | 0.4242 | 0.1808 | 0.3785 |
| pr_auc | 0.6621 | 0.786 | 0.1234 |
| pr_auc_lift | 5.364 | 9.537 | 1 |
| primary_change_relative | 0.1577 |  | -0.4975 |
| skill_primary | 0.5386 |  |  |
| skill_primary_ci_high | 0.6146 |  |  |
| skill_primary_ci_low | 0.3167 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 4 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.08242, held-out 0.1234 on `pr_auc`
