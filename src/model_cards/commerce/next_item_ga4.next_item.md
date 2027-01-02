# Model card: next_item_ga4.next_item

_model `sequence_transformer`, dataset `next_item_ga4`, frozen version 84, primary metric `ndcg_at_10` (higher is better). Generated: 2027-01-01T21:30Z_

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

- ranks products by the probability of being the next product in a GA4 session
- target `target_next_product_id`, dataset `next_item_ga4`

## Out of scope

- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Data

- frame: 578611 rows, columns 6, rows by partition {'test': 578611}
- held-out read: partition test, frozen_delta_version 84, rows 578611, groups 7184
- frame: 587889 rows, columns 6, rows by partition {'validation': 587889}

## Training

- model family: sequence_transformer; MLflow run `c2ac192c5d0745349e9f1fc40b703b48`
- parameters: {'vocab': 1356, 'dim': 64, 'epochs': 2, 'history': 10, 'drawn_items': 1024, 'train_rows': 2603276, 'eval_rows': 587889, 'row_fraction': 1.0}
- library versions: torch 2.14.1+cpu
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | sequence_transformer held-out | sequence_transformer validation | popularity held-out |
|---|---|---|---|
| mrr | 0.3974 | 0.3953 | 0.07083 |
| ndcg_at_10 | 0.4933 | 0.4911 | 0.07525 |
| ndcg_at_20 | 0.5155 | 0.5137 | 0.1041 |
| ndcg_at_5 | 0.4283 | 0.4257 | 0.05381 |
| primary_change_relative | -0.004638 |  | 0.016 |
| recall_at_10 | 0.8283 | 0.8262 | 0.1552 |
| recall_at_20 | 0.9142 | 0.9136 | 0.2704 |
| recall_at_5 | 0.6282 | 0.625 | 0.08799 |
| skill_primary | 0.4181 |  |  |
| skill_primary_ci_high | 0.4293 |  |  |
| skill_primary_ci_low | 0.4153 |  |  |

## Flags

- none

## Conditions and known limits

- none

## Disclosures

- The only baseline is item popularity; there is no baseline that uses the items already seen in the session.
- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `popularity`: validation 0.07647, held-out 0.07525 on `ndcg_at_10`
