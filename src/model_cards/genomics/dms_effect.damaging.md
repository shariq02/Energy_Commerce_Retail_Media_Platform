# Model card: dms_effect.damaging

_model `gbt_lightgbm`, dataset `dms_effect`, frozen version 45, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_damaging`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a mutant is damaging in a deep mutational scan
- target `target_is_damaging`, dataset `dms_effect`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 107106 rows, columns 21, rows by partition {'test': 107106}
- held-out read: partition test, frozen_delta_version 45, rows 107106, groups 399
- frame: 50059 rows, columns 21, rows by partition {'validation': 50059}

## Training

- model family: gbt_lightgbm; MLflow run `24b9b196f81b47fa97ba9c63e5faaf56`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.5925 | 0.4761 | 0.5925 |
| calibration_error | 0.08714 | 0.05139 | 0.08111 |
| log_loss | 0.6724 | 0.6331 | 0.6892 |
| pr_auc | 0.6912 | 0.6619 | 0.5925 |
| pr_auc_lift | 1.166 | 1.39 | 1 |
| primary_change_relative | -0.04422 |  | -0.2445 |
| skill_primary | 0.09861 |  |  |
| skill_primary_ci_high | 0.1524 |  |  |
| skill_primary_ci_low | 0.05043 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.4761, held-out 0.5925 on `pr_auc`
