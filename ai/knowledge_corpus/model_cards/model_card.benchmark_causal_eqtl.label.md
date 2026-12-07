---
unit_id: model_card.benchmark_causal_eqtl.label
kind: model_card
ecosystem: genomics
source:
- path: src/model_cards/genomics/benchmark_causal_eqtl.label.md
  sha256: b17cb7c4bd3de8839fa121ba1deca4dd77d888af8007cb19db75b4847d3b22b6
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: d0591078b5f4b4318651266d7920621078914deaba06e4aa9c559c02c08c38bc
---

# Model card: benchmark_causal_eqtl.label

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
- separates causal from non-causal expression variants on a benchmark set
- target `target_label_integer`, dataset `benchmark_causal_eqtl`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: gbt_lightgbm held-out 0.6946; gbt_lightgbm validation 0.6901; base_rate held-out 0.5141
- skill_primary: gbt_lightgbm held-out 0.1805
- skill_primary_ci_high: gbt_lightgbm held-out 0.1909
- skill_primary_ci_low: gbt_lightgbm held-out 0.169

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.5307, held-out 0.5141 on `pr_auc`
