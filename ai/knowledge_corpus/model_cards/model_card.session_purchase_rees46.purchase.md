---
unit_id: model_card.session_purchase_rees46.purchase
kind: model_card
ecosystem: commerce
source:
- path: src/model_cards/commerce/session_purchase_rees46.purchase.md
  sha256: f499be0f3a9418f2ee5b40f633248f09cb4f0732b84e84f576744fcd5311175a
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: a59c5343f95cc03cae2b10f2dd86783a01a5ca633cec411179b000b4783b07ea
---

# Model card: session_purchase_rees46.purchase

_model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_purchase_after_prefix`
- baseline fallback: `base_rate`

## Intended use
- estimates the probability that a REES46 session ends in a purchase, from the first events of the session
- target `target_purchase_after_prefix`, dataset `session_purchase_rees46`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: gbt_lightgbm held-out 0.44; gbt_lightgbm validation 0.4397; base_rate held-out 0.08171
- skill_primary: gbt_lightgbm held-out 0.3583
- skill_primary_ci_high: gbt_lightgbm held-out 0.3491
- skill_primary_ci_low: gbt_lightgbm held-out 0.3189

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.08128, held-out 0.08171 on `pr_auc`
