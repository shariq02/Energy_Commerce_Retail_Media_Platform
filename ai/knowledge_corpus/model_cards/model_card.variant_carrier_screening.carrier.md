---
unit_id: model_card.variant_carrier_screening.carrier
kind: model_card
ecosystem: genomics
source:
- path: src/model_cards/genomics/variant_carrier_screening.carrier.md
  sha256: 6b7014e5269e2592495bd19eebc07c8be06c8ea529c76bdd2c0aadf2b59b0e9c
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: a267371897a14e42d4dc909df10fb5068d390e267162a65111e05d480111f37e
---

# Model card: variant_carrier_screening.carrier

_model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_is_carrier_screening_candidate`
- baseline fallback: `base_rate`

## Intended use
- estimates the probability that a variant is a carrier-screening candidate
- target `target_is_carrier_screening_candidate`, dataset `variant_carrier_screening`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: gbt_lightgbm held-out 0.647; gbt_lightgbm validation 0.6498; base_rate held-out 0.08873
- skill_primary: gbt_lightgbm held-out 0.5582
- skill_primary_ci_high: gbt_lightgbm held-out 0.5674
- skill_primary_ci_low: gbt_lightgbm held-out 0.5364

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.09026, held-out 0.08873 on `pr_auc`
