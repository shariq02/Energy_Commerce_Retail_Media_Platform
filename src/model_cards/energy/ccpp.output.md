# Model card: ccpp.output

_model `gbt_lightgbm`, dataset `ccpp`, frozen version 149, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_net_output_mw`
- baseline fallback: `train_mean`

## Intended use

- estimates the net electrical output in MW of a combined cycle power plant from its operating conditions
- target `target_net_output_mw`, dataset `ccpp`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 1445 rows, columns 8, rows by partition {'test': 1445}
- held-out read: partition test, frozen_delta_version 149, rows 1445, groups 1445
- frame: 1372 rows, columns 8, rows by partition {'validation': 1372}

## Training

- model family: gbt_lightgbm; MLflow run `453d84d48efa405389a973ed17afb179`
- parameters: {'row_fraction': 1.0, 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: lightgbm 4.7.0
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_lightgbm held-out | gbt_lightgbm validation | train_mean held-out |
|---|---|---|---|
| mae | 2.282 | 2.517 | 15.03 |
| mean_error | -0.08922 | -0.04886 | -0.02244 |
| mean_error_relative | -0.0001964 | -0.0001074 | -4.941e-05 |
| primary_change_relative | -0.0932 |  | 0.01362 |
| rmse | 3.117 | 3.459 | 17.28 |
| skill_mae | 0.8482 | 0.8303 |  |
| skill_primary | 0.8482 |  |  |
| skill_primary_ci_high | 0.8569 |  |  |
| skill_primary_ci_low | 0.837 |  |  |
| skill_rmse | 0.8196 | 0.7972 |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `train_mean`: validation 14.83, held-out 15.03 on `mae`
