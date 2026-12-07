---
unit_id: model_card.benchmark_pathogenic_coding.label
kind: model_card
ecosystem: genomics
source:
- path: src/model_cards/genomics/benchmark_pathogenic_coding.label.md
  sha256: 90c7ecbcf216667f44204bf037a1b899d95a95a3b8f3842217523e4210922845
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: e6c8f109baa9e5c241aec1b70e344cd66c18c8531becb4cf24b06afe09ba4c6d
---

# Model card: benchmark_pathogenic_coding.label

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
- separates pathogenic from benign coding variants on a benchmark set
- target `target_label_integer`, dataset `benchmark_pathogenic_coding`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: gbt_lightgbm held-out 0.9302; gbt_lightgbm validation 0.9489; base_rate held-out 0.4528
- skill_primary: gbt_lightgbm held-out 0.4773
- skill_primary_ci_high: gbt_lightgbm held-out 0.497
- skill_primary_ci_low: gbt_lightgbm held-out 0.4364

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.5545, held-out 0.4528 on `pr_auc`
