# Model card: benchmark_gnomad_balanced.label

_model `logistic`, dataset `benchmark_gnomad_balanced`, frozen version 193, primary metric `pr_auc` (higher is better). Generated: 2026-12-07T18:46Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02

## Purpose and task

- paradigm: supervised; task type: classification
- target: `target_label_integer`
- baseline fallback: `base_rate`

## Intended use

- separates pathogenic from population variants on a balanced benchmark set
- target `target_label_integer`, dataset `benchmark_gnomad_balanced`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 1781890 rows, columns 22, rows by partition {'test': 1781890}
- held-out read: partition test, frozen_delta_version 193, rows 1781890, groups 767574
- frame: 977803 rows, columns 22, rows by partition {'validation': 977803}

## Training

- model family: logistic; MLflow run `2857dab5ca394c668772fac3d085a824`
- parameters: {'row_fraction': 0.55, 'C': 0.1}
- library versions: sklearn 1.7.2
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | logistic held-out | logistic validation | base_rate held-out |
|---|---|---|---|
| base_rate | 0.4992 | 0.5 | 0.4992 |
| calibration_error | 0.0007694 | 2.608e-05 | 0.0007862 |
| log_loss | 0.6931 | 0.6931 | 0.6931 |
| pr_auc | 0.4992 | 0.5 | 0.4992 |
| pr_auc_lift | 1 | 1 | 1 |
| primary_change_relative | 0.001487 |  | 0.001487 |
| skill_primary | 0 |  |  |
| skill_primary_ci_high | 0 |  |  |
| skill_primary_ci_low | 0 |  |  |

## Flags

- skill interval includes zero: interval 0 to 0
- no skill over the baseline: skill 0
- constant predictions: prediction spread is zero

## Conditions and known limits

- skill interval 0 to 0 includes zero

## Disclosures

- none

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `base_rate`: validation 0.5, held-out 0.4992 on `pr_auc`
