---
unit_id: model_card.price_volatility.volatility
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/price_volatility.volatility.md
  sha256: de4f94d2cd98062ff020277968e1e4e835273092e4b6f82bd40ef418f4b0cb72
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: eba3ee65706860cde1b77c93cab560f537ea9b86505ec8ffbf5f9018d4289aa7
---

# Model card: price_volatility.volatility

_model `gbt_lightgbm`, primary metric `mae` (lower is better)_

## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02

## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_price_volatility_next_7d`
- baseline fallback: `persistence`

## Intended use
- estimates the price volatility of the next seven days
- target `target_price_volatility_next_7d`, dataset `price_volatility`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- mae: gbt_lightgbm held-out 12.82; gbt_lightgbm validation 11.63; persistence held-out 12.15
- skill_primary: gbt_lightgbm held-out -0.05516
- skill_primary_ci_high: gbt_lightgbm held-out 0.08164
- skill_primary_ci_low: gbt_lightgbm held-out -0.2736

## Flags
- skill interval includes zero: interval -0.2736 to 0.08164
- no skill over the baseline: skill -0.05516

## Conditions and known limits
- skill interval -0.2736 to 0.08164 includes zero

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `persistence`: validation 12.76, held-out 12.15 on `mae`
