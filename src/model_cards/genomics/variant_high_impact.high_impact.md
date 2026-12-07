# Model card: variant_high_impact.high_impact

_model `gbt_lightgbm`, dataset `variant_high_impact`, frozen version 121, primary metric `pr_auc` (higher is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_high_impact`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a variant has a high predicted impact
- target `target_is_high_impact`, dataset `variant_high_impact`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 720434 rows, columns 329, rows by partition {'test': 720434}
- held-out read: partition test, frozen_delta_version 121, rows 720434, groups 2924
- frame: 158938 rows, columns 329, rows by partition {'validation': 158938}

## Training

- model family: gbt_lightgbm; MLflow run `a95b9d70b17848ae801541fd72a3af3a`
- parameters: {'row_fraction': 0.25, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.3627 | 0.3754 | 0.3627 |
| calibration_error | 0.001725 | 0.001649 | 0.003212 |
| log_loss | 0.09933 | 0.1026 | 0.655 |
| pr_auc | 0.9876 | 0.9874 | 0.3627 |
| pr_auc_lift | 2.723 | 2.63 | 1 |
| primary_change_relative | -0.0001766 |  | 0.03405 |
| skill_primary | 0.6249 |  |  |
| skill_primary_ci_high | 0.7427 |  |  |
| skill_primary_ci_low | 0.5887 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.3754, held-out 0.3627 on `pr_auc`
