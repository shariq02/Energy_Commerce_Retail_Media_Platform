---
unit_id: model_card.gene_disease_progression.strengthened
kind: model_card
ecosystem: genomics
source:
- path: src/model_cards/genomics/gene_disease_progression.strengthened.md
  sha256: 9c673a9cacdf8ce3b108640638caf6373cc79742554e938ba7f248014c9f5676
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: f837ed8cba2d8a927f2ab4c21b77b87a7975cd30fe7685a20cc2f144ccaacc3e
---

# Model card: gene_disease_progression.strengthened

_model `logistic`, primary metric `pr_auc` (higher is better)_

## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_is_strengthened`
- baseline fallback: `base_rate`

## Intended use
- estimates the probability that a gene and disease pair gains evidence from 2021 to 2025
- target `target_is_strengthened`, dataset `gene_disease_progression`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: logistic held-out 0.4335; logistic validation 0.4007; base_rate held-out 0.003532
- skill_primary: logistic held-out 0.43
- skill_primary_ci_high: logistic held-out 0.5119
- skill_primary_ci_low: logistic held-out 0.3929

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.004302, held-out 0.003532 on `pr_auc`
