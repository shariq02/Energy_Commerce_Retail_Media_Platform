---
unit_id: model_card.haploinsufficiency.haploinsufficient
kind: model_card
ecosystem: genomics
source:
- path: src/model_cards/genomics/haploinsufficiency.haploinsufficient.md
  sha256: 2ad1aec1252069d7cca8529c9fdbd5f79f42a12a50721d779d0b14154f03ab48
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: 67edc42763c74d8eeb834310b202076ef9ae1662c8a0c5f4c694e00aa57df4a7
---

# Model card: haploinsufficiency.haploinsufficient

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
- target: `target_is_haploinsufficient`
- baseline fallback: `base_rate`

## Intended use
- estimates the probability that a gene is intolerant of loss of function
- target `target_is_haploinsufficient`, dataset `haploinsufficiency`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: gbt_lightgbm held-out 0.73; gbt_lightgbm validation 0.7194; base_rate held-out 0.1782
- skill_primary: gbt_lightgbm held-out 0.5518
- skill_primary_ci_high: gbt_lightgbm held-out 0.5852
- skill_primary_ci_low: gbt_lightgbm held-out 0.5178

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.1805, held-out 0.1782 on `pr_auc`
