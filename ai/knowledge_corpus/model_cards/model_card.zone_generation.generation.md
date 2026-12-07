---
unit_id: model_card.zone_generation.generation
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/zone_generation.generation.md
  sha256: 73f8096cf392f12fbfe14faf2551a19b5ddc86a7a7ed3c40a4f55e68fd70bf3b
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 805d1483b5342981e3c6e3ca2bf1d2628471426c397b00aa1ba2c2197e0e68fe
---

# Model card: zone_generation.generation

_model `gbt_lightgbm`, primary metric `mae` (lower is better)_

## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R04

## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_generation_mwh`
- baseline fallback: `capacity_factor`

## Intended use
- estimates the generation in MWh of a control zone
- target `target_generation_mwh`, dataset `zone_generation`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- mae: gbt_lightgbm held-out 1.353e+04; gbt_lightgbm validation 8909; capacity_factor held-out 3.187e+04
- skill_primary: gbt_lightgbm held-out 0.5755
- skill_primary_ci_high: gbt_lightgbm held-out 0.6334
- skill_primary_ci_low: gbt_lightgbm held-out 0.5245

## Flags
- validation-to-test degradation above the threshold: primary metric +51.9% worse than on validation

## Conditions and known limits
- primary metric +51.9% worse than on validation; revalidate on newer data before relying on it

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `capacity_factor`: validation 2.571e+04, held-out 3.187e+04 on `mae`
