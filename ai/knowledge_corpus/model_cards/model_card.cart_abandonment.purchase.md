---
unit_id: model_card.cart_abandonment.purchase
kind: model_card
ecosystem: commerce
source:
- path: src/model_cards/commerce/cart_abandonment.purchase.md
  sha256: c5483a913e95a14647daea7b152e3d25c89e2a252e93b7c62ccc99251809cc34
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: 158722e6509131924f3ce27fe0b728eb4dec250afa387b1c9b4af8d1dbf073bb
---

# Model card: cart_abandonment.purchase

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
- target: `target_purchase_after_cart`
- baseline fallback: `base_rate`

## Intended use
- estimates the probability that a REES46 session buys after the first cart event
- target `target_purchase_after_cart`, dataset `cart_abandonment`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: gbt_lightgbm held-out 0.5958; gbt_lightgbm validation 0.596; base_rate held-out 0.3712
- skill_primary: gbt_lightgbm held-out 0.2246
- skill_primary_ci_high: gbt_lightgbm held-out 0.2339
- skill_primary_ci_low: gbt_lightgbm held-out 0.2211

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.3723, held-out 0.3712 on `pr_auc`
