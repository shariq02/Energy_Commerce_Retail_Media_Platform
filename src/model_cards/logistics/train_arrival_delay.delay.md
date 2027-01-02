# Model card: train_arrival_delay.delay

_model `logistic_spark`, dataset `train_arrival_delay`, frozen version 61, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_arrival_delayed`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a train stop arrives six minutes or more late
- target `target_is_arrival_delayed`, dataset `train_arrival_delay`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- held-out read: partition test, frozen_delta_version 61, rows 75035262, time_min 2026-06-01 00:00:00, time_max 2026-11-23 00:00:00, groups 176

## Training

- model family: logistic_spark; MLflow run `3228ae9950f34d1babd45374213889f4`
- parameters: {'row_fraction': 1.0, 'path': 'spark_all_rows', 'spec_model': 'logistic', 'C': 0.1}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | logistic_spark held-out | logistic_spark validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.1617 | 0.1423 | 0.1617 |
| calibration_error | 0.0154 | 0.02803 | 0.0006306 |
| log_loss | 0.4202 | 0.3924 | 0.4424 |
| pr_auc | 0.2744 | 0.2453 | 0.1617 |
| pr_auc_lift | 1.697 | 1.723 | 1 |
| primary_change_relative | -0.1187 |  | -0.1356 |
| skill_primary | 0.1127 |  |  |
| skill_primary_ci_high | 0.1165 |  |  |
| skill_primary_ci_low | 0.1089 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 2 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.1423, held-out 0.1617 on `pr_auc`
