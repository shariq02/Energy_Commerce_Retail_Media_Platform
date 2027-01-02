# Model card: clingen_validity.validity

_model `gbt_lightgbm`, dataset `clingen_validity`, frozen version 47, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_definitive_or_strong`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a gene and disease pair has definitive or strong validity
- target `target_is_definitive_or_strong`, dataset `clingen_validity`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 528 rows, columns 20, rows by partition {'test': 528}
- held-out read: partition test, frozen_delta_version 47, rows 528, groups 451
- frame: 533 rows, columns 20, rows by partition {'validation': 533}

## Training

- model family: gbt_lightgbm; MLflow run `3346827c60d848bcbb76dbe29060da77`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.6288 | 0.6623 | 0.6288 |
| calibration_error | 0.07268 | 0.07281 | 0.01805 |
| log_loss | 0.6257 | 0.621 | 0.6603 |
| pr_auc | 0.7718 | 0.7516 | 0.6288 |
| pr_auc_lift | 1.227 | 1.135 | 1 |
| primary_change_relative | -0.02683 |  | 0.05058 |
| skill_primary | 0.143 |  |  |
| skill_primary_ci_high | 0.1867 |  |  |
| skill_primary_ci_low | 0.1017 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.6623, held-out 0.6288 on `pr_auc`
