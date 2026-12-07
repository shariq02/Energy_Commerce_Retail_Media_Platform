---
unit_id: model_card.session_purchase_ga4.purchase
kind: model_card
ecosystem: commerce
source:
- path: src/model_cards/commerce/session_purchase_ga4.purchase.md
  sha256: da6493930caf4af7ffbde0f6638f769656a8ae897021f1eb6540f73b1321cfc8
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 4b28bca766a43a063ac38e5803750ea24059604f550d33d2e7e807ddbbb8c7f4
---

# Model card: session_purchase_ga4.purchase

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
- estimates the probability that a GA4 session ends in a purchase, from the first events of the session
- target `target_purchase_after_prefix`, dataset `session_purchase_ga4`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: gbt_lightgbm held-out 0.4494; gbt_lightgbm validation 0.3886; base_rate held-out 0.2551
- skill_primary: gbt_lightgbm held-out 0.1943
- skill_primary_ci_high: gbt_lightgbm held-out 0.2227
- skill_primary_ci_low: gbt_lightgbm held-out 0.1688

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.2376, held-out 0.2551 on `pr_auc`
