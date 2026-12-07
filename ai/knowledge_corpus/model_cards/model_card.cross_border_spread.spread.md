---
unit_id: model_card.cross_border_spread.spread
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/cross_border_spread.spread.md
  sha256: a6db04dc43002c99b2d6b2ff2b7b387b3a39bed4cc783ed1aa617edb08d48cb0
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: a6f950984fb8221670079a45cf21d2b993973fd822d5a8a0ad17da45f6149c51
---

# Model card: cross_border_spread.spread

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
- target: `target_spread_eur_per_mwh`
- baseline fallback: `seasonal_naive`

## Intended use
- estimates the day-ahead price spread to a neighbouring market in EUR per MWh
- target `target_spread_eur_per_mwh`, dataset `cross_border_spread`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- mae: gbt_lightgbm held-out 13.01; gbt_lightgbm validation 12.68; seasonal_naive held-out 17.27
- skill_primary: gbt_lightgbm held-out 0.2469
- skill_primary_ci_high: gbt_lightgbm held-out 0.2695
- skill_primary_ci_low: gbt_lightgbm held-out 0.2253

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `seasonal_naive`: validation 16.33, held-out 17.27 on `mae`
