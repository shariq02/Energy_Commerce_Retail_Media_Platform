# Model card: trial_termination.terminated

_model `gbt_lightgbm`, dataset `trial_termination`, frozen version 29, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_terminated`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a clinical trial ends terminated
- target `target_is_terminated`, dataset `trial_termination`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 42604 rows, columns 61, rows by partition {'test': 42604}
- held-out read: partition test, frozen_delta_version 29, rows 42604, time_min 2020-01-01 00:00:00, time_max 2021-12-31 00:00:00, groups 731
- frame: 41529 rows, columns 61, rows by partition {'validation': 41529}

## Training

- model family: gbt_lightgbm; MLflow run `d7ba5a6fc99c4fdb9f63c1cc5471406a`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.0968 | 0.1066 | 0.0968 |
| calibration_error | 0.0381 | 0.04202 | 0.005634 |
| log_loss | 0.2529 | 0.2856 | 0.3182 |
| pr_auc | 0.4696 | 0.4297 | 0.0968 |
| pr_auc_lift | 4.851 | 4.031 | 1 |
| primary_change_relative | -0.0928 |  | 0.09195 |
| skill_primary | 0.3728 |  |  |
| skill_primary_ci_high | 0.388 |  |  |
| skill_primary_ci_low | 0.3553 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.1066, held-out 0.0968 on `pr_auc`
