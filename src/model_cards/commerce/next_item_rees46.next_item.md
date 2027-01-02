# Model card: next_item_rees46.next_item

_model `sequence_transformer`, dataset `next_item_rees46`, frozen version 84, primary metric `ndcg_at_10` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: R10

## Purpose and task

- paradigm: ranking; task type: ranking
- target: `target_next_product_id`
- baseline fallback: `popularity`

## Intended use

- ranks products by the probability of being the next product in a REES46 session
- target `target_next_product_id`, dataset `next_item_rees46`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 6859737 rows, columns 6, rows by partition {'test': 6859737}
- held-out read: partition test, frozen_delta_version 84, rows 6859737, groups 338171
- frame: 6846474 rows, columns 6, rows by partition {'validation': 6846474}

## Training

- model family: sequence_transformer; MLflow run `902db8ebf3804fbbbf8e0ca79f7d064c`
- parameters: {'vocab': 20000, 'dim': 64, 'epochs': 2, 'history': 10, 'drawn_items': 1024, 'train_rows': 16393069, 'eval_rows': 6846474, 'row_fraction': 1.0}
- library versions: torch 2.14.1+cpu
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | sequence_transformer held-out | sequence_transformer validation | popularity held-out |
|---|---|---|---|
| mrr | 0.09853 | 0.09896 | 0.01529 |
| ndcg_at_10 | 0.1158 | 0.1164 | 0.01645 |
| ndcg_at_20 | 0.1323 | 0.1328 | 0.02162 |
| ndcg_at_5 | 0.09719 | 0.09761 | 0.01209 |
| primary_change_relative | 0.004513 |  | 0.004949 |
| recall_at_10 | 0.2006 | 0.2015 | 0.03312 |
| recall_at_20 | 0.2658 | 0.2666 | 0.05365 |
| recall_at_5 | 0.1429 | 0.1434 | 0.01957 |
| skill_primary | 0.09938 |  |  |
| skill_primary_ci_high | 0.1002 |  |  |
| skill_primary_ci_low | 0.09118 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `popularity`: validation 0.01653, held-out 0.01645 on `ndcg_at_10`
