---
unit_id: model_card.lapse_rees46.return
kind: model_card
ecosystem: commerce
source:
- path: src/model_cards/commerce/lapse_rees46.return.md
  sha256: 9b4e7837ea13ea7f03b95d343000d48157a3c8d6bc6b45362f806c7b7e1cc233
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 944515ddaf41947071730a8e31d56cd95225c4706d457ff5d816f711c9fc9916
---

# Model card: lapse_rees46.return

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
- estimates the probability that a REES46 user returns
- target `target_returned`, dataset `lapse_rees46`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: gbt_lightgbm held-out 0.7321; gbt_lightgbm validation 0.7318; base_rate held-out 0.463
- skill_primary: gbt_lightgbm held-out 0.2692
- skill_primary_ci_high: gbt_lightgbm held-out 0.2718
- skill_primary_ci_low: gbt_lightgbm held-out 0.2647

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.4634, held-out 0.463 on `pr_auc`
