# Model card: train_cancellation.canceled

_model `logistic_spark`, dataset `train_cancellation`, frozen version 61, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_canceled`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that the arrival or the departure of a train stop is canceled
- target `target_is_canceled`, dataset `train_cancellation`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- held-out read: partition test, frozen_delta_version 61, rows 85435477, time_min 2026-06-01 00:00:00, time_max 2026-11-23 00:00:00, groups 176

## Training

- model family: logistic_spark; MLflow run `1096fca981974b00b4c4329f91137dd8`
- parameters: {'row_fraction': 1.0, 'path': 'spark_all_rows', 'spec_model': 'logistic', 'C': 0.1}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | logistic_spark held-out | logistic_spark validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.04169 | 0.03122 | 0.04169 |
| calibration_error | 0.01148 | 0.005668 | 0.0004921 |
| log_loss | 0.1754 | 0.1388 | 0.1733 |
| pr_auc | 0.05354 | 0.04223 | 0.04169 |
| pr_auc_lift | 1.284 | 1.353 | 1 |
| primary_change_relative | -0.268 |  | -0.3356 |
| skill_primary | 0.01185 |  |  |
| skill_primary_ci_high | 0.01622 |  |  |
| skill_primary_ci_low | 0.008435 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.03122, held-out 0.04169 on `pr_auc`
