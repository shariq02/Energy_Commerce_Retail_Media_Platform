---
unit_id: model_card.capacity_additions.additions
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/capacity_additions.additions.md
  sha256: 9deb32ae8127b85652135d8166d615556078521f7d68fa81a6c589cd76379fea
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: b4ca6165432356ad1f3b5b57519cb704349a1721916ac42e0282da8ae05983ee
---

# Model card: capacity_additions.additions

_model `poisson_gbt_lightgbm`, primary metric `mae` (lower is better)_

## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02

## Purpose and task
- paradigm: supervised; task type: regression_count
- target: `target_capacity_added_mw`
- baseline fallback: `seasonal_mean`

## Intended use
- estimates the capacity in MW added per period
- target `target_capacity_added_mw`, dataset `capacity_additions`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- mae: poisson_gbt_lightgbm held-out 172.7; poisson_gbt_lightgbm validation 152.2; seasonal_mean held-out 173.8
- skill_primary: poisson_gbt_lightgbm held-out 0.006175
- skill_primary_ci_high: poisson_gbt_lightgbm held-out 0.02099
- skill_primary_ci_low: poisson_gbt_lightgbm held-out -0.01055

## Flags
- skill interval includes zero: interval -0.01055 to 0.02099

## Conditions and known limits
- skill interval -0.01055 to 0.02099 includes zero

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `seasonal_mean`: validation 152, held-out 173.8 on `mae`
