# Model card: gtex_expression.expression

_model `ridge_spark`, dataset `gtex_expression`, frozen version 29, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_log_tpm`
- baseline fallback: `train_mean`

## Intended use

- estimates the log expression level of a gene in a tissue
- target `target_log_tpm`, dataset `gtex_expression`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- held-out read: partition test, frozen_delta_version 29, rows 592144, groups 8708

## Training

- model family: ridge_spark; MLflow run `7043a075dac3450eac6b0dc6ce0ff328`
- parameters: {'row_fraction': 1.0, 'path': 'spark_all_rows', 'spec_model': 'ridge', 'alpha': 1.0}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | ridge_spark held-out | ridge_spark validation | train_mean held-out |
|---|---|---|---|
| mae | 0.3385 | 0.3338 | 0.9451 |
| mean_error | 0.002167 | -0.005343 | 0.006969 |
| mean_error_relative | 0.002999 | -0.00734 | 0.009647 |
| primary_change_relative | 0.01419 |  | -0.008037 |
| rmse | 0.6081 | 0.5923 | 1.25 |
| skill_mae | 0.6418 | 0.6497 |  |
| skill_primary | 0.6418 |  |  |
| skill_primary_ci_high | 0.6491 |  |  |
| skill_primary_ci_low | 0.6338 |  |  |
| skill_rmse | 0.5134 | 0.5298 |  |

## Flags

- predictions outside the target range: share 0.2698

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `train_mean`: validation 0.9528, held-out 0.9451 on `mae`
