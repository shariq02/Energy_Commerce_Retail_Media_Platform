---
unit_id: model_card.session_revenue.revenue
kind: model_card
ecosystem: commerce
source:
- path: src/model_cards/commerce/session_revenue.revenue.md
  sha256: 4a07cbe085c5ecd1b45bbf1de65453335f38ff1ab870aff324fdf9e74b795ae5
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: a0e4535a67613ae007210119360eee0fb49c41b6d7f63efd95dd3ecd905fdbfb
---

# Model card: session_revenue.revenue

_model `ridge`, primary metric `mae` (lower is better)_

## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02

## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_session_revenue`
- baseline fallback: `train_mean`

## Intended use
- estimates the revenue of a GA4 session that ends in a purchase
- target `target_session_revenue`, dataset `session_revenue`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- mae: ridge held-out 56.45; ridge validation 56.88; train_mean held-out 56.98
- skill_primary: ridge held-out 0.009261
- skill_primary_ci_high: ridge held-out 0.0333
- skill_primary_ci_low: ridge held-out -0.02119

## Flags
- skill interval includes zero: interval -0.02119 to 0.0333

## Conditions and known limits
- skill interval -0.02119 to 0.0333 includes zero

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `train_mean`: validation 57.87, held-out 56.98 on `mae`
