---
unit_id: model_card.price_quarter_hour.price
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/price_quarter_hour.price.md
  sha256: b6d83717bef280d9335539dee1b748887797082a6f86c37312d8db1a90bee9ed
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 15c9bc119c6d0bac130cc15fdf7be93035d3cdfcaea7362beffb970ea80c81d0
---

# Model card: price_quarter_hour.price

_model `quantile_gbt_lightgbm`, primary metric `mae` (lower is better)_

## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02, R04, R08

## Purpose and task
- paradigm: supervised; task type: regression_price
- target: `target_price_eur_per_mwh`
- baseline fallback: `persistence`

## Intended use
- estimates the quarter-hour electricity price in EUR per MWh
- target `target_price_eur_per_mwh`, dataset `price_quarter_hour`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- mae: quantile_gbt_lightgbm held-out 39.14; quantile_gbt_lightgbm validation 18.59; persistence held-out 42.93
- skill_primary: quantile_gbt_lightgbm held-out 0.08842
- skill_primary_ci_high: quantile_gbt_lightgbm held-out 0.2287
- skill_primary_ci_low: quantile_gbt_lightgbm held-out -0.1328

## Flags
- validation-to-test degradation above the threshold: primary metric +110.6% worse than on validation
- skill interval includes zero: interval -0.1328 to 0.2287

## Conditions and known limits
- skill interval -0.1328 to 0.2287 includes zero
- primary metric +110.6% worse than on validation; revalidate on newer data before relying on it
- 80% interval covers 41.3%, target 80% plus or minus 10%

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `persistence`: validation 33.15, held-out 42.93 on `mae`
