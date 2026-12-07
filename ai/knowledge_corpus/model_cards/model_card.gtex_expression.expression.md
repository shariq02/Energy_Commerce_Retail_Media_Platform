---
unit_id: model_card.gtex_expression.expression
kind: model_card
ecosystem: genomics
source:
- path: src/model_cards/genomics/gtex_expression.expression.md
  sha256: ce45550ccd33d7b06374306341460fac02b85694f82c0e8d93e3b5376d6af768
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: 6d9b094d85c0c60a4ef89cba099896d85237b12306cfccd2f238c03357a693d4
---

# Model card: gtex_expression.expression

_model `gbt_lightgbm`, primary metric `mae` (lower is better)_

## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_log_tpm`
- baseline fallback: `train_mean`

## Intended use
- estimates the log expression level of a gene in a tissue
- target `target_log_tpm`, dataset `gtex_expression`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- mae: gbt_lightgbm held-out 0.2189; gbt_lightgbm validation 0.2161; train_mean held-out 0.9467
- skill_primary: gbt_lightgbm held-out 0.7688
- skill_primary_ci_high: gbt_lightgbm held-out 0.7794
- skill_primary_ci_low: gbt_lightgbm held-out 0.7641

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `train_mean`: validation 0.9582, held-out 0.9467 on `mae`
