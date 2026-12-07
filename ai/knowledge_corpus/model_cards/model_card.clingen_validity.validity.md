---
unit_id: model_card.clingen_validity.validity
kind: model_card
ecosystem: genomics
source:
- path: src/model_cards/genomics/clingen_validity.validity.md
  sha256: fd847c5b9078a5fd32fadbc30e7aa69903e4734afb5561f3d25a5204c630ace0
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: 893576f478c90942e26052502ad0022e0c307517c5294ecf7d05420e00f40e21
---

# Model card: clingen_validity.validity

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
- target: `target_is_definitive_or_strong`
- baseline fallback: `base_rate`

## Intended use
- estimates the probability that a gene and disease pair has definitive or strong validity
- target `target_is_definitive_or_strong`, dataset `clingen_validity`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: gbt_lightgbm held-out 0.7719; gbt_lightgbm validation 0.7505; base_rate held-out 0.6288
- skill_primary: gbt_lightgbm held-out 0.1431
- skill_primary_ci_high: gbt_lightgbm held-out 0.1856
- skill_primary_ci_low: gbt_lightgbm held-out 0.1036

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.6623, held-out 0.6288 on `pr_auc`
