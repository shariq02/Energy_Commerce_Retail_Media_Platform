# Model card: benchmark_proteingym_clinical.label

_model `gbt_lightgbm`, dataset `benchmark_proteingym_clinical`, frozen version 193, primary metric `pr_auc` (higher is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_label_integer`
- baseline fallback: `base_rate`

## Intended use

- separates clinically pathogenic from benign missense variants
- target `target_label_integer`, dataset `benchmark_proteingym_clinical`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 10036 rows, columns 22, rows by partition {'test': 10036}
- held-out read: partition test, frozen_delta_version 193, rows 10036, groups 381
- frame: 9343 rows, columns 22, rows by partition {'validation': 9343}

## Training

- model family: gbt_lightgbm; MLflow run `156d8df7786c450d9c3d5de65f381cd7`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.5181 | 0.4891 | 0.5181 |
| calibration_error | 0.01479 | 0.01506 | 0.005308 |
| log_loss | 0.5958 | 0.5846 | 0.6925 |
| pr_auc | 0.7472 | 0.7406 | 0.5181 |
| pr_auc_lift | 1.442 | 1.514 | 1 |
| primary_change_relative | -0.008979 |  | -0.05929 |
| skill_primary | 0.2291 |  |  |
| skill_primary_ci_high | 0.2679 |  |  |
| skill_primary_ci_low | 0.1914 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.4891, held-out 0.5181 on `pr_auc`
