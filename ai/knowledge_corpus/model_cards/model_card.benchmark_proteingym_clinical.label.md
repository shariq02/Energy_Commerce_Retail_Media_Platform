---
unit_id: model_card.benchmark_proteingym_clinical.label
kind: model_card
ecosystem: genomics
source:
- path: src/model_cards/genomics/benchmark_proteingym_clinical.label.md
  sha256: d7e3e4ec1932c6ade41188ce5fed8f571e6efc69fc166476dd3bfbb78397c100
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: ea4223671f04bbea05074873e28d73e48d150c34c694228e977a9da333164614
---

# Model card: benchmark_proteingym_clinical.label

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
- separates clinically pathogenic from benign missense variants
- target `target_label_integer`, dataset `benchmark_proteingym_clinical`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: gbt_lightgbm held-out 0.7472; gbt_lightgbm validation 0.7406; base_rate held-out 0.5181
- skill_primary: gbt_lightgbm held-out 0.2291
- skill_primary_ci_high: gbt_lightgbm held-out 0.2679
- skill_primary_ci_low: gbt_lightgbm held-out 0.1914

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.4891, held-out 0.5181 on `pr_auc`
