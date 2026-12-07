---
unit_id: model_card.allele_frequency.frequency
kind: model_card
ecosystem: genomics
source:
- path: src/model_cards/genomics/allele_frequency.frequency.md
  sha256: ffc3bcb5fa6cbeb777dd98ad7e9fdedc5f42d9dcd6109ff2345da0c92dd9d1d2
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: 5a7dd9d1f4564b96a919709d58d44594dd77daf7e9c59eeb135379a7e00e820a
---

# Model card: allele_frequency.frequency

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
- target: `target_log_allele_frequency`
- baseline fallback: `train_mean`

## Intended use
- estimates the log10 of the population allele frequency of a variant
- target `target_log_allele_frequency`, dataset `allele_frequency`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- mae: gbt_lightgbm held-out 0.4114; gbt_lightgbm validation 0.4205; train_mean held-out 0.8254
- skill_primary: gbt_lightgbm held-out 0.5016
- skill_primary_ci_high: gbt_lightgbm held-out 0.5151
- skill_primary_ci_low: gbt_lightgbm held-out 0.4919

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `train_mean`: validation 0.838, held-out 0.8254 on `mae`
