# Model card: bias.bias

_model `gbt_lightgbm`, dataset `bias`, frozen version 123, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R07, R10, R11

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_bias_mwh`
- baseline fallback: `zero_correction`

## Intended use

- estimates the bias of the published generation forecast in MWh, per forecast scope
- target `target_bias_mwh`, dataset `bias`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 1859 rows, columns 90, rows by partition {'test': 1859}
- held-out read: partition test, frozen_delta_version 123, rows 1859, time_min 2026-01-01 00:00:00, time_max 2026-11-10 00:00:00, groups 314
- frame: 1091 rows, columns 90, rows by partition {'validation': 1091}

## Training

- model family: gbt_lightgbm; MLflow run `859c29d70ae742dfa2db63c1f202b000`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | zero_correction held-out |
|---|---|---|---|
| mae | 1.941e+04 | 1.837e+04 | 9.421e+04 |
| mean_error | -253 | 6000 | 7.184e+04 |
| mean_error_relative | -0.002685 | 0.06537 | 0.7625 |
| primary_change_relative | 0.05691 |  | 0.02652 |
| rmse | 2.787e+04 | 2.653e+04 | 1.951e+05 |
| skill_mae | 0.794 | 0.7999 |  |
| skill_primary | 0.794 |  |  |
| skill_primary_ci_high | 0.816 |  |  |
| skill_primary_ci_low | 0.7722 |  |  |
| skill_rmse | 0.8571 | 0.8618 |  |

## Segments

| segment | skill | decision | detail |
|---|---|---|---|
| offshore_wind | -0.09928 | not_approved | negative skill |
| onshore_wind | -0.02859 | not_approved | negative skill |
| other | 0.974 | approved_with_conditions | no segment interval |
| photovoltaic | 0.05977 | approved_with_conditions | no segment interval |
| total | 0.3443 | approved_with_conditions | no segment interval |
| wind_and_photovoltaic | 0.02564 | approved_with_conditions | no segment interval |

## Flags

- none

## Conditions and known limits

- segments not approved: offshore_wind, onshore_wind
- segments with positive skill but no uncertainty interval, conditional until an interval is recorded: other (0.974), photovoltaic (0.0598), total (0.344), wind_and_photovoltaic (0.0256)

## Disclosures

- the held-out partition was read in at least 4 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `zero_correction`: validation 9.178e+04, held-out 9.421e+04 on `mae`
