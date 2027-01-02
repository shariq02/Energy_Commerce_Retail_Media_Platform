# Model card: home_energy_purchase_monthly.units_added

_model `ridge`, dataset `home_energy_purchase_monthly`, frozen version 23, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: regression_count
- target: `target_units_added`
- baseline fallback: `last_three_months`

## Intended use

- estimates the number of home solar and battery units that start in a district and month
- target `target_units_added`, dataset `home_energy_purchase_monthly`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 13200 rows, columns 21, rows by partition {'test': 13200}
- held-out read: partition test, frozen_delta_version 23, rows 13200, time_min 2025-08-01 00:00:00, time_max 2026-06-01 00:00:00, groups 11
- frame: 7200 rows, columns 21, rows by partition {'validation': 7200}

## Training

- model family: ridge; MLflow run `20017de069db4e24804d297a09abbff4`
- parameters: {'row_fraction': 1.0, 'alpha': 100.0}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | ridge held-out | ridge validation | last_three_months held-out |
|---|---|---|---|
| mae | 23.8 | 22.96 | 32.68 |
| mean_error | 5.446 | 0.07021 | 1.034 |
| mean_error_relative | 0.05749 | 0.0006745 | 0.01092 |
| primary_change_relative | 0.03654 |  | 0.1592 |
| rmse | 35.39 | 34.97 | 48.2 |
| skill_mae | 0.2719 | 0.1857 |  |
| skill_primary | 0.2719 |  |  |
| skill_primary_ci_high | 0.4213 |  |  |
| skill_primary_ci_low | 0.1236 |  |  |
| skill_rmse | 0.2658 | 0.2096 |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 2 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `last_three_months`: validation 28.2, held-out 32.68 on `mae`
