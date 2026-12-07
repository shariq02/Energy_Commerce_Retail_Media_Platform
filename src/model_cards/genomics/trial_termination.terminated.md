# Model card: trial_termination.terminated

_model `gbt_lightgbm`, dataset `trial_termination`, frozen version 16, primary metric `pr_auc` (higher is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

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

- frame: 42254 rows, columns 49, rows by partition {'test': 42254}
- held-out read: partition test, frozen_delta_version 16, rows 42254, time_min 2020-01-01 00:00:00, time_max 2021-12-31 00:00:00, groups 731
- frame: 41393 rows, columns 49, rows by partition {'validation': 41393}

## Training

- model family: gbt_lightgbm; MLflow run `abbabd7363824c8ca4b781ab886ee72a`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.09651 | 0.1065 | 0.09651 |
| calibration_error | 0.03783 | 0.04202 | 0.005925 |
| log_loss | 0.256 | 0.2894 | 0.3175 |
| pr_auc | 0.4546 | 0.4148 | 0.09651 |
| pr_auc_lift | 4.71 | 3.896 | 1 |
| primary_change_relative | -0.09594 |  | 0.09351 |
| skill_primary | 0.3581 |  |  |
| skill_primary_ci_high | 0.3734 |  |  |
| skill_primary_ci_low | 0.3415 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.1065, held-out 0.09651 on `pr_auc`
