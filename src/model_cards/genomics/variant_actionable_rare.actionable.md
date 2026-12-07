# Model card: variant_actionable_rare.actionable

_model `gbt_lightgbm`, dataset `variant_actionable_rare`, frozen version 121, primary metric `pr_auc` (higher is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_clinically_actionable_rare_variant`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a rare variant is clinically actionable
- target `target_is_clinically_actionable_rare_variant`, dataset `variant_actionable_rare`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 323398 rows, columns 224, rows by partition {'test': 323398}
- held-out read: partition test, frozen_delta_version 121, rows 323398, groups 2795
- frame: 192655 rows, columns 224, rows by partition {'validation': 192655}

## Training

- model family: gbt_lightgbm; MLflow run `cd9c5283aecd4de2a35215a9509a3f60`
- parameters: {'row_fraction': 0.65, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.01487 | 0.01378 | 0.01487 |
| calibration_error | 0.0003428 | 0.000354 | 0.0004207 |
| log_loss | 0.00668 | 0.006503 | 0.07733 |
| pr_auc | 0.9505 | 0.9456 | 0.01487 |
| pr_auc_lift | 63.94 | 68.64 | 1 |
| primary_change_relative | -0.005178 |  | -0.07921 |
| skill_primary | 0.9357 |  |  |
| skill_primary_ci_high | 0.9549 |  |  |
| skill_primary_ci_low | 0.9369 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.01378, held-out 0.01487 on `pr_auc`
