# Model card: variant_carrier_screening.carrier

_model `gbt_spark`, dataset `variant_carrier_screening`, frozen version 220, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_carrier_screening_candidate`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a variant is a carrier-screening candidate
- target `target_is_carrier_screening_candidate`, dataset `variant_carrier_screening`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- held-out read: partition test, frozen_delta_version 220, rows 321244, groups 3179

## Training

- model family: gbt_spark; MLflow run `7480b136d86c4b5582018428b15a2265`
- parameters: {'row_fraction': 1.0, 'path': 'spark_all_rows', 'spec_model': 'gbt_lightgbm', 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_spark held-out | gbt_spark validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.08815 | 0.09027 | 0.08815 |
| calibration_error | 0.01114 | 0.009424 | 0.001029 |
| log_loss | 0.1843 | 0.1878 | 0.2982 |
| pr_auc | 0.6022 | 0.6028 | 0.08815 |
| pr_auc_lift | 6.832 | 6.678 | 1 |
| primary_change_relative | 0.0008835 |  | 0.02347 |
| skill_primary | 0.5141 |  |  |
| skill_primary_ci_high | 0.5204 |  |  |
| skill_primary_ci_low | 0.5053 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.09027, held-out 0.08815 on `pr_auc`
