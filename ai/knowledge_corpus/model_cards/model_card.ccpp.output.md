---
unit_id: model_card.ccpp.output
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/ccpp.output.md
  sha256: 100bdadbfba17ab6a50d4c0057de8186351cd38de7d48c292af62acf64295418
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 4e334de7bc362385e937ed18cbf34a826f25b46a3be1528c75a680c1b3b9ce98
---

# Model card: ccpp.output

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
- target: `target_net_output_mw`
- baseline fallback: `train_mean`

## Intended use
- estimates the net electrical output in MW of a combined cycle power plant from its operating conditions
- target `target_net_output_mw`, dataset `ccpp`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- mae: gbt_lightgbm held-out 2.273; gbt_lightgbm validation 2.503; train_mean held-out 15.03
- skill_primary: gbt_lightgbm held-out 0.8488
- skill_primary_ci_high: gbt_lightgbm held-out 0.8582
- skill_primary_ci_low: gbt_lightgbm held-out 0.8413

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `train_mean`: validation 14.79, held-out 15.03 on `mae`
