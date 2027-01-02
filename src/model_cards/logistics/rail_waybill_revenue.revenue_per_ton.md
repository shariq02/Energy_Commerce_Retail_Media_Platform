# Model card: rail_waybill_revenue.revenue_per_ton

_model `gbt_spark`, dataset `rail_waybill_revenue`, frozen version 61, primary metric `mae` (lower is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: regression
- target: `target_revenue_per_ton_usd`
- baseline fallback: `train_mean`

## Intended use

- estimates the freight revenue per ton of a rail waybill in US dollars
- target `target_revenue_per_ton_usd`, dataset `rail_waybill_revenue`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- held-out read: partition test, frozen_delta_version 61, rows 4081741, time_min 2023-01-01 00:00:00, time_max 2024-12-31 00:00:00, groups 731

## Training

- model family: gbt_spark; MLflow run `6391c5f614984d46846478ebfc89fa77`
- parameters: {'row_fraction': 1.0, 'path': 'spark_all_rows', 'spec_model': 'gbt_lightgbm', 'n_estimators': 300, 'learning_rate': 0.05, 'num_leaves': 31}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | gbt_spark held-out | gbt_spark validation | train_mean held-out |
|---|---|---|---|
| mae | 58.04 | 53.77 | 83.52 |
| mean_error | -21.31 | -12.92 | -2.932 |
| mean_error_relative | -0.1846 | -0.1218 | -0.0254 |
| primary_change_relative | 0.07941 |  | 0.06115 |
| rmse | 282.8 | 218 | 292.1 |
| skill_mae | 0.3051 | 0.3169 |  |
| skill_primary | 0.3051 |  |  |
| skill_primary_ci_high | 0.3083 |  |  |
| skill_primary_ci_low | 0.3019 |  |  |
| skill_rmse | 0.03171 | 0.04733 |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 2 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `train_mean`: validation 78.71, held-out 83.52 on `mae`
