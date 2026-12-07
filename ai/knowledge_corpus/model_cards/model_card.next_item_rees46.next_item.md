---
unit_id: model_card.next_item_rees46.next_item
kind: model_card
ecosystem: commerce
source:
- path: src/model_cards/commerce/next_item_rees46.next_item.md
  sha256: 5b3a93b2153012b7b6b5fc389bd161de0b1b0b6c09e5dbb55bdd70f4563db195
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 6729782593487fa74e0ae79fad22dd097ab2c4744f312262afb7c7cc55fa1406
---

# Model card: next_item_rees46.next_item

_model `sequence_transformer`, primary metric `ndcg_at_10` (higher is better)_

## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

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

## Primary metric
- ndcg_at_10: sequence_transformer held-out 0.09919; sequence_transformer validation 0.0963; popularity held-out 0.01693
- skill_primary: sequence_transformer held-out 0.08227
- skill_primary_ci_high: sequence_transformer held-out 0.08695
- skill_primary_ci_low: sequence_transformer held-out 0.07947

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `popularity`: validation 0.01624, held-out 0.01693 on `ndcg_at_10`
