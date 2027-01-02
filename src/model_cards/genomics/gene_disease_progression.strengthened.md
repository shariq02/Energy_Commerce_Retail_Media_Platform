# Model card: gene_disease_progression.strengthened

_model `logistic`, dataset `gene_disease_progression`, frozen version 47, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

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

- frame: 431399 rows, columns 43, rows by partition {'test': 431399}
- held-out read: partition test, frozen_delta_version 47, rows 431399, groups 4300
- frame: 426338 rows, columns 43, rows by partition {'validation': 426338}

## Training

- model family: logistic; MLflow run `eaf6a398b9804da8b08b101579d266a6`
- parameters: {'row_fraction': 1.0, 'C': 0.1}
- library versions: sklearn 1.7.2
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | logistic held-out | logistic validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.003618 | 0.004342 | 0.003618 |
| calibration_error | 0.0004205 | 0.0005183 | 0.0003351 |
| log_loss | 0.01156 | 0.01383 | 0.02397 |
| pr_auc | 0.4193 | 0.4112 | 0.003618 |
| pr_auc_lift | 115.9 | 94.7 | 1 |
| primary_change_relative | -0.01972 |  | 0.1666 |
| skill_primary | 0.4157 |  |  |
| skill_primary_ci_high | 0.538 |  |  |
| skill_primary_ci_low | 0.4195 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.004342, held-out 0.003618 on `pr_auc`
