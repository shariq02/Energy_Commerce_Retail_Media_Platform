# Model card: price_quarter_hour.negative_price

_model `logistic`, dataset `price_quarter_hour`, frozen version 22, primary metric `pr_auc` (higher is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_negative_price`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a quarter-hour has a negative electricity price
- target `target_is_negative_price`, dataset `price_quarter_hour`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 30336 rows, columns 44, rows by partition {'test': 30336}
- held-out read: partition test, frozen_delta_version 22, rows 30336, time_min 2026-01-01 00:00:00, time_max 2026-11-12 00:00:00, groups 316
- frame: 17476 rows, columns 44, rows by partition {'validation': 17476}

## Training

- model family: logistic; MLflow run `e17c345110ff41e9ba11b35aec8b310e`
- parameters: {'row_fraction': 1.0, 'C': 0.1}
- library versions: sklearn 1.7.2
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | logistic held-out | logistic validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.06131 | 0.04252 | 0.06131 |
| calibration_error | 0.02958 | 0.009228 | 0.01381 |
| log_loss | 0.1087 | 0.08719 | 0.232 |
| pr_auc | 0.7244 | 0.5941 | 0.06131 |
| pr_auc_lift | 11.82 | 13.97 | 1 |
| primary_change_relative | -0.2194 |  | -0.4421 |
| skill_primary | 0.6631 |  |  |
| skill_primary_ci_high | 0.7645 |  |  |
| skill_primary_ci_low | 0.4843 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.04252, held-out 0.06131 on `pr_auc`
