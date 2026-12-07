# Model card: gene_pharmacogene.pharmacogene

_model `gbt_lightgbm`, dataset `gene_pharmacogene`, frozen version 51, primary metric `pr_auc` (higher is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_pharmacogene`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a gene is a pharmacogene
- target `target_is_pharmacogene`, dataset `gene_pharmacogene`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 34195 rows, columns 713, rows by partition {'test': 34195}
- held-out read: partition test, frozen_delta_version 51, rows 34195, groups 34195
- frame: 34657 rows, columns 713, rows by partition {'validation': 34657}

## Training

- model family: gbt_lightgbm; MLflow run `0d74b6a235a04603b1c5f6826934ac6a`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.1096 | 0.1086 | 0.1096 |
| calibration_error | 0.002286 | 0.002075 | 0.0004594 |
| log_loss | 0.02288 | 0.02281 | 0.3457 |
| pr_auc | 0.9939 | 0.9937 | 0.1096 |
| pr_auc_lift | 9.068 | 9.152 | 1 |
| primary_change_relative | -0.000179 |  | -0.009471 |
| skill_primary | 0.8843 |  |  |
| skill_primary_ci_high | 0.8876 |  |  |
| skill_primary_ci_low | 0.8811 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.1086, held-out 0.1096 on `pr_auc`
