---
unit_id: model_card.next_item_ga4.next_item
kind: model_card
ecosystem: commerce
source:
- path: src/model_cards/commerce/next_item_ga4.next_item.md
  sha256: 90b7c640f762a7c0cfe47dfd7f1cea7233db76a7e80b456bed334a7b3443d1b6
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: b398e6b4229752b903b85ffb272df0565a231bc236048c7d536d9db89f0e77e5
---

# Model card: next_item_ga4.next_item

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
- ranks products by the probability of being the next product in a GA4 session
- target `target_next_product_id`, dataset `next_item_ga4`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- ndcg_at_10: sequence_transformer held-out 0.4674; sequence_transformer validation 0.4689; popularity held-out 0.0749
- skill_primary: sequence_transformer held-out 0.3925
- skill_primary_ci_high: sequence_transformer held-out 0.4032
- skill_primary_ci_low: sequence_transformer held-out 0.3899

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- The only baseline is item popularity; there is no baseline that uses the items already seen in the session.

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `popularity`: validation 0.07576, held-out 0.0749 on `ndcg_at_10`
