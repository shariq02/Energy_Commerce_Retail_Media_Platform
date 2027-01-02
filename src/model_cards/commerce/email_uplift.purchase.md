# Model card: email_uplift.purchase

_model `gbt_lightgbm`, dataset `email_uplift`, frozen version 63, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_purchased_after_email`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a customer buys after a randomised e-mail; it does not measure the effect of the e-mail
- target `target_purchased_after_email`, dataset `email_uplift`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 9466 rows, columns 12, rows by partition {'test': 9466}
- held-out read: partition test, frozen_delta_version 63, rows 9466, groups 9466
- frame: 9508 rows, columns 12, rows by partition {'validation': 9508}

## Training

- model family: gbt_lightgbm; MLflow run `49dc3b74af8a45aea5cda013940586b2`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.009296 | 0.008519 | 0.009296 |
| calibration_error | 0.0004389 | 0.0003767 | 0.0002128 |
| log_loss | 0.05391 | 0.04835 | 0.05275 |
| pr_auc | 0.02861 | 0.01635 | 0.009296 |
| pr_auc_lift | 3.078 | 1.919 | 1 |
| primary_change_relative | -0.7502 |  | -0.09124 |
| skill_primary | 0.01931 |  |  |
| skill_primary_ci_high | 0.05102 |  |  |
| skill_primary_ci_low | 0.001236 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 2 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.008519, held-out 0.009296 on `pr_auc`
