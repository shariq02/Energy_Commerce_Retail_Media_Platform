# Model card: depmap_essentiality.essential

_model `gbt_lightgbm`, dataset `depmap_essentiality`, frozen version 18, primary metric `pr_auc` (higher is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_essential`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a gene is essential in a cell line
- target `target_is_essential`, dataset `depmap_essentiality`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 144421 rows, columns 747, rows by partition {'test': 144421}
- held-out read: partition test, frozen_delta_version 18, rows 144421, groups 2745
- frame: 72719 rows, columns 747, rows by partition {'validation': 72719}

## Training

- model family: gbt_lightgbm; MLflow run `4eef3bd1e4d543a7afa0c99623a16276`
- parameters: {'row_fraction': 0.5, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 15, 'min_child_samples': 50}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.09781 | 0.09901 | 0.09781 |
| calibration_error | 0.01217 | 0.006281 | 0.007058 |
| log_loss | 0.1909 | 0.1804 | 0.3205 |
| pr_auc | 0.6319 | 0.6692 | 0.09781 |
| pr_auc_lift | 6.46 | 6.759 | 1 |
| primary_change_relative | 0.05568 |  | 0.01212 |
| skill_primary | 0.5341 |  |  |
| skill_primary_ci_high | 0.5842 |  |  |
| skill_primary_ci_low | 0.4821 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.09901, held-out 0.09781 on `pr_auc`
