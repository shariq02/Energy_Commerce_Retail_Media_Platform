# Model card: benchmark_pathogenic_coding.label

_model `gbt_lightgbm`, dataset `benchmark_pathogenic_coding`, frozen version 353, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_label_integer`
- baseline fallback: `base_rate`

## Intended use

- separates pathogenic from benign coding variants on a benchmark set
- target `target_label_integer`, dataset `benchmark_pathogenic_coding`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 1018 rows, columns 23, rows by partition {'test': 1018}
- held-out read: partition test, frozen_delta_version 353, rows 1018
- frame: 5737 rows, columns 23, rows by partition {'validation': 5737}

## Training

- model family: gbt_lightgbm; MLflow run `1ec663b6bbee4825827a0e2acdd07a78`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.4528 | 0.5545 | 0.4528 |
| calibration_error | 0.0286 | 0.01176 | 0.1129 |
| log_loss | 0.2103 | 0.225 | 0.7143 |
| pr_auc | 0.9302 | 0.9488 | 0.4528 |
| pr_auc_lift | 2.054 | 1.711 | 1 |
| primary_change_relative | 0.01964 |  | 0.1833 |
| skill_primary | 0.4774 |  |  |
| skill_primary_ci_high | 0.4952 |  |  |
| skill_primary_ci_low | 0.4343 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.5545, held-out 0.4528 on `pr_auc`
