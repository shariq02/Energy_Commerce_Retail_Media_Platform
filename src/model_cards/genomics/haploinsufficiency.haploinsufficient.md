# Model card: haploinsufficiency.haploinsufficient

_model `gbt_lightgbm`, dataset `haploinsufficiency`, frozen version 98, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_haploinsufficient`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a gene is intolerant of loss of function
- target `target_is_haploinsufficient`, dataset `haploinsufficiency`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 2637 rows, columns 703, rows by partition {'test': 2637}
- held-out read: partition test, frozen_delta_version 98, rows 2637, groups 2637
- frame: 2687 rows, columns 703, rows by partition {'validation': 2687}

## Training

- model family: gbt_lightgbm; MLflow run `8dec5324305a45bf81d94365f974a22e`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.1782 | 0.1805 | 0.1782 |
| calibration_error | 0.0174 | 0.008578 | 0.004159 |
| log_loss | 0.2782 | 0.2739 | 0.4688 |
| pr_auc | 0.7185 | 0.7316 | 0.1782 |
| pr_auc_lift | 4.031 | 4.053 | 1 |
| primary_change_relative | 0.01791 |  | 0.01255 |
| skill_primary | 0.5403 |  |  |
| skill_primary_ci_high | 0.573 |  |  |
| skill_primary_ci_low | 0.5044 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 4 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.1805, held-out 0.1782 on `pr_auc`
