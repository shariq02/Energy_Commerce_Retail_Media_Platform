# Model card: benchmark_causal_eqtl.label

_model `gbt_lightgbm`, dataset `benchmark_causal_eqtl`, frozen version 193, primary metric `pr_auc` (higher is better). Generated: 2026-12-07T18:46Z_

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

- separates causal from non-causal expression variants on a benchmark set
- target `target_label_integer`, dataset `benchmark_causal_eqtl`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 8862 rows, columns 23, rows by partition {'test': 8862}
- held-out read: partition test, frozen_delta_version 193, rows 8862
- frame: 12735 rows, columns 23, rows by partition {'validation': 12735}

## Training

- model family: gbt_lightgbm; MLflow run `69b0f17d9b2846e387fafef93d820808`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.5141 | 0.5307 | 0.5141 |
| calibration_error | 0.0265 | 0.02381 | 0.02087 |
| log_loss | 0.6441 | 0.6536 | 0.6936 |
| pr_auc | 0.6946 | 0.6901 | 0.5141 |
| pr_auc_lift | 1.351 | 1.3 | 1 |
| primary_change_relative | -0.00655 |  | 0.03135 |
| skill_primary | 0.1805 |  |  |
| skill_primary_ci_high | 0.1909 |  |  |
| skill_primary_ci_low | 0.169 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.5307, held-out 0.5141 on `pr_auc`
