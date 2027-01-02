# Model card: variant_actionable_rare.actionable

_model `gbt_spark`, dataset `variant_actionable_rare`, frozen version 220, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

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

- held-out read: partition test, frozen_delta_version 220, rows 321244, groups 3179

## Training

- model family: gbt_spark; MLflow run `643db389580041339654bacfbf728c80`
- parameters: {'row_fraction': 1.0, 'path': 'spark_all_rows', 'spec_model': 'gbt_lightgbm', 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_spark held-out | gbt_spark validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.01486 | 0.01388 | 0.01486 |
| calibration_error | 0.008414 | 0.008337 | 0.0005394 |
| log_loss | 0.01632 | 0.01633 | 0.07732 |
| pr_auc | 0.9285 | 0.9163 | 0.01486 |
| pr_auc_lift | 62.46 | 66.02 | 1 |
| primary_change_relative | -0.01328 |  | -0.07091 |
| skill_primary | 0.9136 |  |  |
| skill_primary_ci_high | 0.9182 |  |  |
| skill_primary_ci_low | 0.9044 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.01388, held-out 0.01486 on `pr_auc`
