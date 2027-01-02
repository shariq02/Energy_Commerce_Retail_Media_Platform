# Model card: honda_anomaly.anomaly

_model `forecast_residual_lightgbm`, dataset `honda_anomaly`, frozen version 54, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `offline_only`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R09, R10

## Purpose and task

- paradigm: unsupervised; task type: anomaly
- target: `injected_anomaly`
- baseline fallback: `seasonal_zscore`

## Intended use

- scores Honda site energy readings for anomalies; the evidence rests on injected anomalies
- target `injected_anomaly`, dataset `honda_anomaly`
- restricted to offline only (see the conditions below)

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 26277 rows, columns 21, rows by partition {'test': 26277}
- held-out read: partition test, frozen_delta_version 54, rows 26277, time_min 2022-12-31 23:00:00, time_max 2023-12-31 21:00:00, groups 8759

## Training

- model family: forecast_residual_lightgbm; MLflow run `e7106e3e35594dd9ad4f70390f13ed99`
- parameters: {'inject_rate': 0.02, 'flag_quantile': 0.99, 'injected_rows': 537, 'row_fraction': 1.0}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | forecast_residual_lightgbm held-out | forecast_residual_lightgbm validation | seasonal_zscore held-out |
|---|---|---|---|
| flag_rate | 0.03048 | 0.03106 | 0.03124 |
| injected_rows | 575 |  | 575 |
| pr_auc | 0.5582 | 0.6477 | 0.357 |
| precision | 0.3192 | 0.314 | 0.266 |
| primary_change_relative | 0.1383 |  | 0.1923 |
| recall | 0.64 | 0.6872 | 0.5061 |
| skill_primary | 0.2011 |  |  |
| skill_primary_ci_high | 0.307 |  |  |
| skill_primary_ci_low | 0.08295 |  |  |
| threshold | 4.325 | 4.325 | 2.546 |

## Flags

- none

## Conditions and known limits

- offline evidence only; operational feasibility is not shown

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `seasonal_zscore`: validation 0.442, held-out 0.357 on `pr_auc`
