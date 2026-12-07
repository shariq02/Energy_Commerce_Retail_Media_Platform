---
unit_id: model_card.benchmark_gnomad_balanced.label
kind: model_card
ecosystem: genomics
source:
- path: src/model_cards/genomics/benchmark_gnomad_balanced.label.md
  sha256: 00db10b1bc1397542679e26a8b374bf24e8da2c84eb7da2f7de0ad2f9e38ad11
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: 7ac5a3ce0202ce4a74645e98d4b166ca6eff7670c991e94ff55391ab9ee9d20b
---

# Model card: benchmark_gnomad_balanced.label

_model `logistic`, primary metric `pr_auc` (higher is better)_

## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02

## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_label_integer`
- baseline fallback: `base_rate`

## Intended use
- separates pathogenic from population variants on a balanced benchmark set
- target `target_label_integer`, dataset `benchmark_gnomad_balanced`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: logistic held-out 0.4992; logistic validation 0.5; base_rate held-out 0.4992
- skill_primary: logistic held-out 0
- skill_primary_ci_high: logistic held-out 0
- skill_primary_ci_low: logistic held-out 0

## Flags
- skill interval includes zero: interval 0 to 0
- no skill over the baseline: skill 0
- constant predictions: prediction spread is zero

## Conditions and known limits
- skill interval 0 to 0 includes zero

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.5, held-out 0.4992 on `pr_auc`
