# Model card: benchmark_maps.label

_model `gbt_lightgbm`, dataset `benchmark_maps`, frozen version 353, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_label_integer`
- baseline fallback: `base_rate`

## Intended use

- scores variants on the MAPS benchmark set
- target `target_label_integer`, dataset `benchmark_maps`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 12565 rows, columns 22, rows by partition {'test': 12565}
- held-out read: partition test, frozen_delta_version 353, rows 12565
- frame: 19076 rows, columns 22, rows by partition {'validation': 19076}

## Training

- model family: gbt_lightgbm; MLflow run `8c4b2c8249684bb795c737e23f82a056`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.4851 | 0.3132 | 0.4851 |
| calibration_error | 0.1922 | 0.05212 | 0.2216 |
| log_loss | 0.6748 | 0.4716 | 0.8045 |
| pr_auc | 0.7576 | 0.7143 | 0.4851 |
| pr_auc_lift | 1.562 | 2.281 | 1 |
| primary_change_relative | -0.06061 |  | -0.5487 |
| skill_primary | 0.2726 |  |  |
| skill_primary_ci_high | 0.2815 |  |  |
| skill_primary_ci_low | 0.262 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.3132, held-out 0.4851 on `pr_auc`
