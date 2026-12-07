# Model card: gene_disease_progression.strengthened

_model `logistic`, dataset `gene_disease_progression`, frozen version 26, primary metric `pr_auc` (higher is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_strengthened`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a gene and disease pair gains evidence from 2021 to 2025
- target `target_is_strengthened`, dataset `gene_disease_progression`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 146962 rows, columns 43, rows by partition {'test': 146962}
- held-out read: partition test, frozen_delta_version 26, rows 146962, groups 3599
- frame: 144810 rows, columns 43, rows by partition {'validation': 144810}

## Training

- model family: logistic; MLflow run `cec964ced2d343579d32d15d38b74310`
- parameters: {'row_fraction': 1.0, 'C': 0.1}
- library versions: sklearn 1.7.2
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | logistic held-out | logistic validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.003532 | 0.004302 | 0.003532 |
| calibration_error | 0.0005218 | 0.0004433 | 0.0004465 |
| log_loss | 0.0113 | 0.01393 | 0.02349 |
| pr_auc | 0.4335 | 0.4007 | 0.003532 |
| pr_auc_lift | 122.8 | 93.14 | 1 |
| primary_change_relative | -0.08181 |  | 0.1791 |
| skill_primary | 0.43 |  |  |
| skill_primary_ci_high | 0.5119 |  |  |
| skill_primary_ci_low | 0.3929 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.004302, held-out 0.003532 on `pr_auc`
