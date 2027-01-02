# Model card: rail_accident_severity.casualty

_model `gbt_lightgbm`, dataset `rail_accident_severity`, frozen version 61, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_has_casualty`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a reported rail accident kills or injures a person
- target `target_has_casualty`, dataset `rail_accident_severity`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 16346 rows, columns 28, rows by partition {'test': 16346}
- held-out read: partition test, frozen_delta_version 61, rows 16346, time_min 2023-01-01 00:00:00, time_max 2026-09-30 00:00:00, groups 1369
- frame: 8665 rows, columns 28, rows by partition {'validation': 8665}

## Training

- model family: gbt_lightgbm; MLflow run `60f78850175d4796891a6f452902b0d2`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.2234 | 0.2155 | 0.2234 |
| calibration_error | 0.006828 | 0.01641 | 0.01135 |
| log_loss | 0.3444 | 0.3446 | 0.5316 |
| pr_auc | 0.6981 | 0.6725 | 0.2234 |
| pr_auc_lift | 3.125 | 3.121 | 1 |
| primary_change_relative | -0.03809 |  | -0.03692 |
| skill_primary | 0.4747 |  |  |
| skill_primary_ci_high | 0.4859 |  |  |
| skill_primary_ci_low | 0.4633 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 2 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.2155, held-out 0.2234 on `pr_auc`
