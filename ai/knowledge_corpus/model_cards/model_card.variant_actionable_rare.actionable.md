---
unit_id: model_card.variant_actionable_rare.actionable
kind: model_card
ecosystem: genomics
source:
- path: src/model_cards/genomics/variant_actionable_rare.actionable.md
  sha256: 92ecfaa52e3eeed95a3d37bb66fd90d47ef94ef643db6e81511ec37dfe3ccbbc
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: 711741620fe44e6f6d559ad7b0dd0f68150b1cd5f21152c6eb52a679d3e608ad
---

# Model card: variant_actionable_rare.actionable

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
- target: `target_is_clinically_actionable_rare_variant`
- baseline fallback: `base_rate`

## Intended use
- estimates the probability that a rare variant is clinically actionable
- target `target_is_clinically_actionable_rare_variant`, dataset `variant_actionable_rare`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: gbt_lightgbm held-out 0.9505; gbt_lightgbm validation 0.9456; base_rate held-out 0.01487
- skill_primary: gbt_lightgbm held-out 0.9357
- skill_primary_ci_high: gbt_lightgbm held-out 0.9549
- skill_primary_ci_low: gbt_lightgbm held-out 0.9369

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.01378, held-out 0.01487 on `pr_auc`
