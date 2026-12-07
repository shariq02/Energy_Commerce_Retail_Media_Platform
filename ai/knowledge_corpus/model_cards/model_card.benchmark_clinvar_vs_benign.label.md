---
unit_id: model_card.benchmark_clinvar_vs_benign.label
kind: model_card
ecosystem: genomics
source:
- path: src/model_cards/genomics/benchmark_clinvar_vs_benign.label.md
  sha256: 7cba4bc236e1b51ca0864e3c8c4440f4892095445db71f418184b8269bf9a961
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: fce11a456178cab4a35e992b6e0b17bfbfa66da51f233435be8af6bd8de97f49
---

# Model card: benchmark_clinvar_vs_benign.label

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
- separates ClinVar variants from benign variants on a benchmark set
- target `target_label_integer`, dataset `benchmark_clinvar_vs_benign`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: gbt_lightgbm held-out 0.9089; gbt_lightgbm validation 0.9204; base_rate held-out 0.4339
- skill_primary: gbt_lightgbm held-out 0.475
- skill_primary_ci_high: gbt_lightgbm held-out 0.5065
- skill_primary_ci_low: gbt_lightgbm held-out 0.4323

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.4667, held-out 0.4339 on `pr_auc`
