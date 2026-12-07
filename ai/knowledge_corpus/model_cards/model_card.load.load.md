---
unit_id: model_card.load.load
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/load.load.md
  sha256: c16da6b307687b2a703282158d6c17e32624e4c11637671c7989315d27924ea5
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 7d6f9206b51d009aaa8a421ce52e9d4d70161144b37214485dfabe344c89cd27
---

# Model card: load.load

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
- target: `target_value_mwh`
- baseline fallback: `seasonal_mean`

## Intended use
- estimates the electricity load in MWh
- target `target_value_mwh`, dataset `load`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- mae: gbt_lightgbm held-out 2.459e+04; gbt_lightgbm validation 2.299e+04; seasonal_mean held-out 6.491e+04
- skill_primary: gbt_lightgbm held-out 0.6212
- skill_primary_ci_high: gbt_lightgbm held-out 0.6603
- skill_primary_ci_low: gbt_lightgbm held-out 0.5786

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `seasonal_mean`: validation 5.7e+04, held-out 6.491e+04 on `mae`
