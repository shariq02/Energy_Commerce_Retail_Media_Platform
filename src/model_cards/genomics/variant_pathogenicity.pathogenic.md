# Model card: variant_pathogenicity.pathogenic

_model `logistic_spark`, dataset `variant_pathogenicity`, frozen version 220, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_pathogenic`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a variant is pathogenic from its annotation
- target `target_is_pathogenic`, dataset `variant_pathogenicity`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- held-out read: partition test, frozen_delta_version 220, rows 303651, groups 4534

## Training

- model family: logistic_spark; MLflow run `7b6c1dc2ed0d403fa72a257b28848702`
- parameters: {'row_fraction': 1.0, 'path': 'spark_all_rows', 'spec_model': 'logistic', 'C': 0.1}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | logistic_spark held-out | logistic_spark validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.2221 | 0.2115 | 0.2221 |
| calibration_error | 0.004837 | 0.00491 | 0.01681 |
| log_loss | 0.05349 | 0.05737 | 0.5304 |
| pr_auc | 0.9905 | 0.9882 | 0.2221 |
| pr_auc_lift | 4.459 | 4.672 | 1 |
| primary_change_relative | -0.002343 |  | -0.05022 |
| skill_primary | 0.7684 |  |  |
| skill_primary_ci_high | 0.7889 |  |  |
| skill_primary_ci_low | 0.749 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.2115, held-out 0.2221 on `pr_auc`
