---
unit_id: model_card.price_daily.price
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/price_daily.price.md
  sha256: d8c6e906bd28d5022a4bf351fb321dd344eecb96df5d22e88ef34be2eca35241
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 838e8781f6aa3e1c9b77392420fe0fd1ef62a075e369e54ce894a66abfc8474d
---

# Model card: price_daily.price

_model `quantile_gbt_lightgbm`, primary metric `mae` (lower is better)_

## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R04

## Purpose and task
- paradigm: supervised; task type: regression_price
- target: `target_price_eur_per_mwh`
- baseline fallback: `seasonal_naive`

## Intended use
- estimates the daily electricity price in EUR per MWh
- target `target_price_eur_per_mwh`, dataset `price_daily`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- mae: quantile_gbt_lightgbm held-out 20.29; quantile_gbt_lightgbm validation 12.45; seasonal_naive held-out 32.74
- skill_primary: quantile_gbt_lightgbm held-out 0.3804
- skill_primary_ci_high: quantile_gbt_lightgbm held-out 0.4744
- skill_primary_ci_low: quantile_gbt_lightgbm held-out 0.2794

## Flags
- validation-to-test degradation above the threshold: primary metric +63.0% worse than on validation

## Conditions and known limits
- primary metric +63.0% worse than on validation; revalidate on newer data before relying on it

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `seasonal_naive`: validation 28.04, held-out 32.74 on `mae`
