---
unit_id: model_card.lapse_ga4.return
kind: model_card
ecosystem: commerce
source:
- path: src/model_cards/commerce/lapse_ga4.return.md
  sha256: 67781aa3a2ebacb972874a3886f657d54ea9cff06a560ef167f8d65008e0c7d7
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 8308312696acf5633a147e3044ba946a80f4c3c88ff84a110c27183fa15d53cb
---

# Model card: lapse_ga4.return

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
- target: `target_returned`
- baseline fallback: `base_rate`

## Intended use
- estimates the probability that a GA4 user returns
- target `target_returned`, dataset `lapse_ga4`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: gbt_lightgbm held-out 0.1872; gbt_lightgbm validation 0.2094; base_rate held-out 0.07814
- skill_primary: gbt_lightgbm held-out 0.109
- skill_primary_ci_high: gbt_lightgbm held-out 0.1375
- skill_primary_ci_low: gbt_lightgbm held-out 0.08881

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.07863, held-out 0.07814 on `pr_auc`
