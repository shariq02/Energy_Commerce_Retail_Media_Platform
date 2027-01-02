# Model card: survival.unit_lifetime

_model `boosted_cox_xgboost`, dataset `survival`, frozen version 149, primary metric `concordance` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R10, R12

## Purpose and task

- paradigm: survival; task type: survival
- target: `target_duration_years`
- baseline fallback: `kaplan_meier`

## Intended use

- estimates the lifetime in years of a generation unit and its probability of still being in operation after 1, 3 and 5 years
- target `target_duration_years`, dataset `survival`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 5245 rows, columns 21, rows by partition {'test': 5245}
- held-out read: partition test, frozen_delta_version 149, rows 5244, groups 5244
- frame: 5244 rows, columns 21, rows by partition {'validation': 5244}
- events in the frozen data, train: 1897 of 24471 rows
- events in the frozen data, validation: 407 of 5244 rows
- events in the held-out partition: not recorded

## Training

- model family: boosted_cox_xgboost; MLflow run `67708785fa3b4ddab50456b9f5c29e98`
- parameters: {'entry': 'ignored', 'row_fraction': 1.0}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | boosted_cox_xgboost held-out | boosted_cox_xgboost validation | kaplan_meier held-out |
|---|---|---|---|
| brier_1y | 0.0007246 | 0.0008569 | 0.001169 |
| brier_3y | 0.0008786 | 0.001596 | 0.001779 |
| brier_5y | 0.0007345 | 0.001452 | 0.001779 |
| calibration_gap_1y | 0.0001399 | 0.0008838 | 3.078e-05 |
| calibration_gap_3y | 9.175e-05 | 0.000457 | 0.0003225 |
| calibration_gap_5y | 0.0008366 | 0.0002034 | 4.071e-05 |
| concordance | 0.9667 | 0.9674 | 0.5031 |
| primary_change_relative | 0.0007459 |  | 0.001765 |
| skill_primary | 0.4636 |  |  |
| skill_primary_ci_high | 0.4693 |  |  |
| skill_primary_ci_low | 0.4576 |  |  |

## Flags

- none

## Conditions and known limits

- 5-year calibration gap 0.000837 against 4.07e-05 for the baseline; predicted risk is less well calibrated than the baseline
- the number of events in the held-out partition was not recorded; the concordance and Brier scores rest on an unknown number of events
- revalidate on a new frozen dataset version, with the held-out event count recorded, before relying on the risk values

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `kaplan_meier`: validation 0.504, held-out 0.5031 on `concordance`
