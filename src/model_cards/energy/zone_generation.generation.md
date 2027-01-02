# Model card: zone_generation.generation

_model `gbt_lightgbm`, dataset `zone_generation`, frozen version 149, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R04, R10

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_generation_mwh`
- baseline fallback: `capacity_factor`

## Intended use

- estimates the generation in MWh of a control zone
- target `target_generation_mwh`, dataset `zone_generation`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 3138 rows, columns 20, rows by partition {'test': 3138}
- held-out read: partition test, frozen_delta_version 149, rows 3138, time_min 2026-01-01 00:00:00, time_max 2026-11-10 00:00:00, groups 314
- frame: 1820 rows, columns 20, rows by partition {'validation': 1820}

## Training

- model family: gbt_lightgbm; MLflow run `fc4ae4c6191c4ff282ea2da512caf214`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | capacity_factor held-out |
|---|---|---|---|
| mae | 8916 | 7194 | 2.809e+04 |
| mean_error | -5222 | -1402 | 6125 |
| mean_error_relative | -0.08299 | -0.02473 | 0.09735 |
| primary_change_relative | 0.2393 |  | 0.06137 |
| rmse | 1.345e+04 | 1.144e+04 | 4.294e+04 |
| skill_mae | 0.6826 | 0.7282 |  |
| skill_primary | 0.6826 |  |  |
| skill_primary_ci_high | 0.7079 |  |  |
| skill_primary_ci_low | 0.6605 |  |  |
| skill_rmse | 0.6866 | 0.7268 |  |

## Flags

- validation-to-test degradation above the threshold: primary metric +23.9% worse than on validation

## Conditions and known limits

- primary metric +23.9% worse than on validation; revalidate on newer data before relying on it

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `capacity_factor`: validation 2.646e+04, held-out 2.809e+04 on `mae`
