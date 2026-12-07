---
unit_id: model_card.dms_effect.damaging
kind: model_card
ecosystem: genomics
source:
- path: src/model_cards/genomics/dms_effect.damaging.md
  sha256: a7de353996cb5926d1c1e2367c13e13e53ccbb3bd4c956e06208ba01627e437d
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: 4cd51ab16c27aed6fad3c8d80414fabd12769cbdd9668dd464955b5c40e140ee
---

# Model card: dms_effect.damaging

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
- target: `target_is_damaging`
- baseline fallback: `base_rate`

## Intended use
- estimates the probability that a mutant is damaging in a deep mutational scan
- target `target_is_damaging`, dataset `dms_effect`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: gbt_lightgbm held-out 0.6912; gbt_lightgbm validation 0.6619; base_rate held-out 0.5925
- skill_primary: gbt_lightgbm held-out 0.09861
- skill_primary_ci_high: gbt_lightgbm held-out 0.1524
- skill_primary_ci_low: gbt_lightgbm held-out 0.05043

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.4761, held-out 0.5925 on `pr_auc`
