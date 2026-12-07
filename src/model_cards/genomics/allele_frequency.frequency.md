# Model card: allele_frequency.frequency

_model `gbt_lightgbm`, dataset `allele_frequency`, frozen version 16, primary metric `mae` (lower is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_log_allele_frequency`
- baseline fallback: `train_mean`

## Intended use

- estimates the log10 of the population allele frequency of a variant
- target `target_log_allele_frequency`, dataset `allele_frequency`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 155192 rows, columns 223, rows by partition {'test': 155192}
- held-out read: partition test, frozen_delta_version 16, rows 155192, groups 11133
- frame: 145318 rows, columns 223, rows by partition {'validation': 145318}

## Training

- model family: gbt_lightgbm; MLflow run `0136db4e9bae43fb8dcad4b8c31b9c93`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | train_mean held-out |
|---|---|---|---|
| mae | 0.4114 | 0.4205 | 0.8254 |
| mean_error | -0.01367 | 0.001504 | 0.02319 |
| mean_error_relative | -0.003141 | 0.0003467 | 0.005331 |
| primary_change_relative | -0.02147 |  | -0.01507 |
| rmse | 0.5927 | 0.605 | 1.153 |
| skill_mae | 0.5016 | 0.4983 |  |
| skill_primary | 0.5016 |  |  |
| skill_primary_ci_high | 0.5151 |  |  |
| skill_primary_ci_low | 0.4919 |  |  |
| skill_rmse | 0.4858 | 0.4828 |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `train_mean`: validation 0.838, held-out 0.8254 on `mae`
