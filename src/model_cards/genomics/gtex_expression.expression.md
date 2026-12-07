# Model card: gtex_expression.expression

_model `gbt_lightgbm`, dataset `gtex_expression`, frozen version 16, primary metric `mae` (lower is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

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

- frame: 148682 rows, columns 708, rows by partition {'test': 148682}
- held-out read: partition test, frozen_delta_version 16, rows 148682, groups 8708
- frame: 52530 rows, columns 708, rows by partition {'validation': 52530}

## Training

- model family: gbt_lightgbm; MLflow run `b9893879329d4ff79b9086ba865e759a`
- parameters: {'row_fraction': 0.35, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | train_mean held-out |
|---|---|---|---|
| mae | 0.2189 | 0.2161 | 0.9467 |
| mean_error | 0.003537 | -0.001893 | 0.009 |
| mean_error_relative | 0.004891 | -0.002562 | 0.01245 |
| primary_change_relative | 0.0129 |  | -0.01194 |
| rmse | 0.4555 | 0.4501 | 1.249 |
| skill_mae | 0.7688 | 0.7744 |  |
| skill_primary | 0.7688 |  |  |
| skill_primary_ci_high | 0.7794 |  |  |
| skill_primary_ci_low | 0.7641 |  |  |
| skill_rmse | 0.6353 | 0.6442 |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `train_mean`: validation 0.9582, held-out 0.9467 on `mae`
