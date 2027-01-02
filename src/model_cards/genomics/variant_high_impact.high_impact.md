# Model card: variant_high_impact.high_impact

_model `logistic_spark`, dataset `variant_high_impact`, frozen version 220, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_high_impact`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a variant has a high predicted impact
- target `target_is_high_impact`, dataset `variant_high_impact`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- held-out read: partition test, frozen_delta_version 220, rows 704726, groups 5661

## Training

- model family: logistic_spark; MLflow run `6b413d711a004d4c80641196bed397cb`
- parameters: {'row_fraction': 1.0, 'path': 'spark_all_rows', 'spec_model': 'logistic', 'C': 0.1}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | logistic_spark held-out | logistic_spark validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.3691 | 0.3737 | 0.3691 |
| calibration_error | 0.004018 | 0.005064 | 0.004321 |
| log_loss | 0.138 | 0.1392 | 0.6585 |
| pr_auc | 0.9772 | 0.9766 | 0.3691 |
| pr_auc_lift | 2.647 | 2.613 | 1 |
| primary_change_relative | -0.0006714 |  | 0.01215 |
| skill_primary | 0.6081 |  |  |
| skill_primary_ci_high | 0.6149 |  |  |
| skill_primary_ci_low | 0.5998 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.3737, held-out 0.3691 on `pr_auc`
