# Model card: price_spike.spike

_model `logistic`, dataset `price_spike`, frozen version 66, primary metric `pr_auc` (higher is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R04

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_price_spike`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that the day-ahead price is above 1.5 times the median of the previous 90 days
- target `target_is_price_spike`, dataset `price_spike`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 681 rows, columns 96, rows by partition {'test': 681}
- held-out read: partition test, frozen_delta_version 66, rows 681, time_min 2025-01-01 00:00:00, time_max 2026-11-12 00:00:00, groups 681
- frame: 364 rows, columns 96, rows by partition {'validation': 364}

## Training

- model family: logistic; MLflow run `1f98110279714693a8ca45dab9e643e0`
- parameters: {'row_fraction': 1.0, 'C': 0.1}
- library versions: sklearn 1.7.2
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | logistic held-out | logistic validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.08664 | 0.06319 | 0.08664 |
| calibration_error | 0.02885 | 0.04257 | 0.01961 |
| log_loss | 0.218 | 0.1594 | 0.2968 |
| pr_auc | 0.4305 | 0.5708 | 0.08664 |
| pr_auc_lift | 4.969 | 9.033 | 1 |
| primary_change_relative | 0.2457 |  | -0.3711 |
| skill_primary | 0.3439 |  |  |
| skill_primary_ci_high | 0.4874 |  |  |
| skill_primary_ci_low | 0.2243 |  |  |

## Flags

- validation-to-test degradation above the threshold: primary metric +24.6% worse than on validation

## Conditions and known limits

- primary metric +24.6% worse than on validation; revalidate on newer data before relying on it

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.06319, held-out 0.08664 on `pr_auc`
