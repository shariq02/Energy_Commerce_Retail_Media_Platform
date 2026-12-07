---
unit_id: model_card.variant_high_impact.high_impact
kind: model_card
ecosystem: genomics
source:
- path: src/model_cards/genomics/variant_high_impact.high_impact.md
  sha256: e63ff444e6e81c60c2324cb7e91b882be585098029a7f79a50973d2734dd5e45
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: 9d45d2217eed2a4f3941675384b16b09bafd46cc6d6fb9d8bba667ab574aac6e
---

# Model card: variant_high_impact.high_impact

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
- target: `target_is_high_impact`
- baseline fallback: `base_rate`

## Intended use
- estimates the probability that a variant has a high predicted impact
- target `target_is_high_impact`, dataset `variant_high_impact`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: gbt_lightgbm held-out 0.9876; gbt_lightgbm validation 0.9874; base_rate held-out 0.3627
- skill_primary: gbt_lightgbm held-out 0.6249
- skill_primary_ci_high: gbt_lightgbm held-out 0.7427
- skill_primary_ci_low: gbt_lightgbm held-out 0.5887

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.3754, held-out 0.3627 on `pr_auc`
