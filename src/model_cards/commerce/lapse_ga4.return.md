# Model card: lapse_ga4.return

_model `gbt_lightgbm`, dataset `lapse_ga4`, frozen version 63, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_returned`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a GA4 user returns
- target `target_returned`, dataset `lapse_ga4`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 6872 rows, columns 11, rows by partition {'test': 6872}
- held-out read: partition test, frozen_delta_version 63, rows 6872, groups 6872
- frame: 6524 rows, columns 11, rows by partition {'validation': 6524}

## Training

- model family: gbt_lightgbm; MLflow run `0eae0065d86449d4995f67f745a95ff1`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.07814 | 0.07863 | 0.07814 |
| calibration_error | 0.009426 | 0.007929 | 0.02073 |
| log_loss | 0.2567 | 0.2543 | 0.2768 |
| pr_auc | 0.1872 | 0.2094 | 0.07814 |
| pr_auc_lift | 2.395 | 2.663 | 1 |
| primary_change_relative | 0.1061 |  | 0.006226 |
| skill_primary | 0.109 |  |  |
| skill_primary_ci_high | 0.1328 |  |  |
| skill_primary_ci_low | 0.08903 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.07863, held-out 0.07814 on `pr_auc`
