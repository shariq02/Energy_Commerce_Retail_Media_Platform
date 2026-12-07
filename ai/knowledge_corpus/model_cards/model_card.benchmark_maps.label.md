---
unit_id: model_card.benchmark_maps.label
kind: model_card
ecosystem: genomics
source:
- path: src/model_cards/genomics/benchmark_maps.label.md
  sha256: 290104317111008af82743e4332e1fede2e6b659e0f2bc98ba02185c07e4a9fa
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: c53e25dd6ce700419a77b2ea4edbbd82f4710dfa76a6d5bfc426484ac334fbd0
---

# Model card: benchmark_maps.label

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
- target: `target_label_integer`
- baseline fallback: `base_rate`

## Intended use
- scores variants on the MAPS benchmark set
- target `target_label_integer`, dataset `benchmark_maps`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: gbt_lightgbm held-out 0.7576; gbt_lightgbm validation 0.7143; base_rate held-out 0.4851
- skill_primary: gbt_lightgbm held-out 0.2726
- skill_primary_ci_high: gbt_lightgbm held-out 0.2811
- skill_primary_ci_low: gbt_lightgbm held-out 0.2627

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.3132, held-out 0.4851 on `pr_auc`
