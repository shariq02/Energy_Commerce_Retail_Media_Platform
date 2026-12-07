---
unit_id: model_card.depmap_essentiality.essential
kind: model_card
ecosystem: genomics
source:
- path: src/model_cards/genomics/depmap_essentiality.essential.md
  sha256: a8bf93c2427e3301b11bdf475a2d3d1d2828fe76daddeeba2aac7e3035b7148e
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: 0f86f01bf020e024a771b68ad82be7f955b71a3fb9005a5d32207e26c6939f8d
---

# Model card: depmap_essentiality.essential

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
- target: `target_is_essential`
- baseline fallback: `base_rate`

## Intended use
- estimates the probability that a gene is essential in a cell line
- target `target_is_essential`, dataset `depmap_essentiality`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: gbt_lightgbm held-out 0.6319; gbt_lightgbm validation 0.6692; base_rate held-out 0.09781
- skill_primary: gbt_lightgbm held-out 0.5341
- skill_primary_ci_high: gbt_lightgbm held-out 0.5842
- skill_primary_ci_low: gbt_lightgbm held-out 0.4821

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.09901, held-out 0.09781 on `pr_auc`
