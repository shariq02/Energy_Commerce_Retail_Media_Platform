# Model card: late_delivery_order.late

_model `logistic`, dataset `late_delivery_order`, frozen version 61, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R04, R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_delivered_late`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a marketplace order is delivered after its estimated delivery date
- target `target_is_delivered_late`, dataset `late_delivery_order`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 12652 rows, columns 62, rows by partition {'test': 12652}
- held-out read: partition test, frozen_delta_version 61, rows 12652, time_min 2018-07-01 00:00:00, time_max 2018-09-03 00:00:00
- frame: 10775 rows, columns 62, rows by partition {'validation': 10775}

## Training

- model family: logistic; MLflow run `b6f9a24801724d7aafdcec873402767f`
- parameters: {'row_fraction': 1.0, 'C': 10.0}
- library versions: sklearn 1.7.2
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | logistic held-out | logistic validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.05896 | 0.06599 | 0.05896 |
| calibration_error | 0.01551 | 0.0161 | 0.01779 |
| log_loss | 0.2257 | 0.2284 | 0.2265 |
| pr_auc | 0.07284 | 0.1555 | 0.05896 |
| pr_auc_lift | 1.235 | 2.357 | 1 |
| primary_change_relative | 0.5316 |  | 0.1064 |
| skill_primary | 0.01388 |  |  |
| skill_primary_ci_high | 0.02166 |  |  |
| skill_primary_ci_low | 0.007792 |  |  |

## Flags

- validation-to-test degradation above the threshold: primary metric +53.2% worse than on validation

## Conditions and known limits

- primary metric +53.2% worse than on validation; revalidate on newer data before relying on it

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.06599, held-out 0.05896 on `pr_auc`
