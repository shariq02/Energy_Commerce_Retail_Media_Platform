---
unit_id: model_card.price_spike.spike
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/price_spike.spike.md
  sha256: 23d9f1728f7f1d8948f00eb1844ab67e07ca5ccfb2738289467c3c3966e2e9e1
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: adc22d3249ac0cc19412a694652e5d277365d95f620a6c0d5b11fa1b937825c0
---

# Model card: price_spike.spike

_model `logistic`, primary metric `pr_auc` (higher is better)_

## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R04

## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_is_price_spike`
- baseline fallback: `base_rate`

## Intended use
- estimates the probability that the day-ahead price is above 1.5 times the median of the previous 90 days
- target `target_is_price_spike`, dataset `price_spike`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: logistic held-out 0.4305; logistic validation 0.5708; base_rate held-out 0.08664
- skill_primary: logistic held-out 0.3439
- skill_primary_ci_high: logistic held-out 0.4874
- skill_primary_ci_low: logistic held-out 0.2243

## Flags
- validation-to-test degradation above the threshold: primary metric +24.6% worse than on validation

## Conditions and known limits
- primary metric +24.6% worse than on validation; revalidate on newer data before relying on it

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.06319, held-out 0.08664 on `pr_auc`
