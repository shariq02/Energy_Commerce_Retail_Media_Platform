# Model card: citation_class.top_quarter

_model `gbt_lightgbm`, dataset `citation_class`, frozen version 13, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_top_quarter_cited`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a work is in the top quarter of the citations per year of its publication year
- target `target_is_top_quarter_cited`, dataset `citation_class`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 3990 rows, columns 11, rows by partition {'test': 3990}
- held-out read: partition test, frozen_delta_version 13, rows 3990
- frame: 2279 rows, columns 11, rows by partition {'validation': 2279}

## Training

- model family: gbt_lightgbm; MLflow run `0c0e7defc786465795c693f5f4fafbe6`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.2456 | 0.2457 | 0.2456 |
| calibration_error | 0.0744 | 0.08386 | 0.002088 |
| log_loss | 0.4962 | 0.5024 | 0.5575 |
| pr_auc | 0.4743 | 0.4836 | 0.2456 |
| pr_auc_lift | 1.931 | 1.968 | 1 |
| primary_change_relative | 0.01915 |  | 0.0004386 |
| skill_primary | 0.2287 |  |  |
| skill_primary_ci_high | 0.2623 |  |  |
| skill_primary_ci_low | 0.2016 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 2 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.2457, held-out 0.2456 on `pr_auc`
