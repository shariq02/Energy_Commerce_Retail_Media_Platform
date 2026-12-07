---
unit_id: model_card.price_quarter_hour.negative_price
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/price_quarter_hour.negative_price.md
  sha256: 74c93633af0706ec2869beb02fc0cec1401efd73a7b3b56c9d9a799e4884cfb4
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 6712ba1ee7d901d798d4125f4ad8a4df2c5dfb22d4a72a9d19bc9692219ece4f
---

# Model card: price_quarter_hour.negative_price

_model `logistic`, primary metric `pr_auc` (higher is better)_

## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_is_negative_price`
- baseline fallback: `base_rate`

## Intended use
- estimates the probability that a quarter-hour has a negative electricity price
- target `target_is_negative_price`, dataset `price_quarter_hour`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: logistic held-out 0.7244; logistic validation 0.5941; base_rate held-out 0.06131
- skill_primary: logistic held-out 0.6631
- skill_primary_ci_high: logistic held-out 0.7645
- skill_primary_ci_low: logistic held-out 0.4843

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.04252, held-out 0.06131 on `pr_auc`
