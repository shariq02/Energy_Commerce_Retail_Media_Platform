---
unit_id: model_card.gene_cancer_role.cancer_role
kind: model_card
ecosystem: genomics
source:
- path: src/model_cards/genomics/gene_cancer_role.cancer_role.md
  sha256: 66dda77ea27e51dbedfb3ea9ef357088007bbe6352fd3445a33ba9a38a8d0e85
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: 619b04d26a9fc2c92b4eaa477c7d1dd7d7f29ef46b7eee849cae45f9a06eb569
---

# Model card: gene_cancer_role.cancer_role

_model `gbt_lightgbm`, primary metric `balanced_accuracy` (higher is better)_

## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task
- paradigm: supervised; task type: multiclass
- target: `target_gene_cancer_role`
- baseline fallback: `majority_class`

## Intended use
- predicts the cancer role class of a gene
- target `target_gene_cancer_role`, dataset `gene_cancer_role`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- balanced_accuracy: gbt_lightgbm held-out 0.8598; gbt_lightgbm validation 0.8474; majority_class held-out 0.3333
- skill_primary: gbt_lightgbm held-out 0.5265
- skill_primary_ci_high: gbt_lightgbm held-out 0.578
- skill_primary_ci_low: gbt_lightgbm held-out 0.4796

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `majority_class`: validation 0.3333, held-out 0.3333 on `balanced_accuracy`
