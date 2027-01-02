# Model card: depmap_essentiality.essential

_model `logistic_spark`, dataset `depmap_essentiality`, frozen version 47, primary metric `pr_auc` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_is_essential`
- baseline fallback: `base_rate`

## Intended use

- estimates the probability that a gene is essential in a cell line
- target `target_is_essential`, dataset `depmap_essentiality`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- held-out read: partition test, frozen_delta_version 47, rows 3616878, groups 2745

## Training

- model family: logistic_spark; MLflow run `f1ef82a508bf4db3bb6235855563709e`
- parameters: {'row_fraction': 1.0, 'path': 'spark_all_rows', 'spec_model': 'logistic', 'C': 0.1}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | logistic_spark held-out | logistic_spark validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.0992 | 0.1016 | 0.0992 |
| calibration_error | 0.01221 | 0.009361 | 0.005729 |
| log_loss | 0.21 | 0.2051 | 0.3235 |
| pr_auc | 0.5599 | 0.6161 | 0.0992 |
| pr_auc_lift | 5.644 | 6.066 | 1 |
| primary_change_relative | 0.09117 |  | 0.02328 |
| skill_primary | 0.4607 |  |  |
| skill_primary_ci_high | 0.5008 |  |  |
| skill_primary_ci_low | 0.416 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.1016, held-out 0.0992 on `pr_auc`
