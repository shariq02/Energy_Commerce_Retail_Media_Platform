# Model card: variant_carrier_screening.carrier

_model `gbt_lightgbm`, dataset `variant_carrier_screening`, frozen version 121, primary metric `pr_auc` (higher is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_carrier_screening_candidate`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a variant is a carrier-screening candidate
- target `target_is_carrier_screening_candidate`, dataset `variant_carrier_screening`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 323398 rows, columns 225, rows by partition {'test': 323398}
- held-out read: partition test, frozen_delta_version 121, rows 323398, groups 2795
- frame: 266221 rows, columns 225, rows by partition {'validation': 266221}

## Training

- model family: gbt_lightgbm; MLflow run `ca2f0fe555fc4c70bf213195e3c030a3`
- parameters: {'row_fraction': 0.9, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.08873 | 0.09026 | 0.08873 |
| calibration_error | 0.003595 | 0.001532 | 0.0002258 |
| log_loss | 0.1697 | 0.1717 | 0.2996 |
| pr_auc | 0.647 | 0.6498 | 0.08873 |
| pr_auc_lift | 7.292 | 7.199 | 1 |
| primary_change_relative | 0.004368 |  | 0.01695 |
| skill_primary | 0.5582 |  |  |
| skill_primary_ci_high | 0.5674 |  |  |
| skill_primary_ci_low | 0.5364 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.09026, held-out 0.08873 on `pr_auc`
