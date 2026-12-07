# Model card: cart_abandonment.purchase

_model `gbt_lightgbm`, dataset `cart_abandonment`, frozen version 98, primary metric `pr_auc` (higher is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_purchase_after_cart`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a REES46 session buys after the first cart event
- target `target_purchase_after_cart`, dataset `cart_abandonment`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 262908 rows, columns 28, rows by partition {'test': 262908}
- held-out read: partition test, frozen_delta_version 98, rows 262908, groups 124157
- frame: 260464 rows, columns 28, rows by partition {'validation': 260464}

## Training

- model family: gbt_lightgbm; MLflow run `e451ce62a3e64d719f30d84448c08b9f`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.3712 | 0.3723 | 0.3712 |
| calibration_error | 0.09125 | 0.08909 | 0.1355 |
| log_loss | 0.6137 | 0.6138 | 0.6967 |
| pr_auc | 0.5958 | 0.596 | 0.3712 |
| pr_auc_lift | 1.605 | 1.601 | 1 |
| primary_change_relative | 0.0003005 |  | 0.002983 |
| skill_primary | 0.2246 |  |  |
| skill_primary_ci_high | 0.2339 |  |  |
| skill_primary_ci_low | 0.2211 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.3723, held-out 0.3712 on `pr_auc`
