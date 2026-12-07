---
unit_id: model_card.retail_demand_monthly.volume_change
kind: model_card
ecosystem: commerce
source:
- path: src/model_cards/commerce/retail_demand_monthly.volume_change.md
  sha256: 3eef7999b05ff1a018d567e1b88d99b4b0afa321d632a6d9c27b0996f26c191e
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: 9ec162c5e25fd8cb1f2ad7edb701e856dafa05ddb561e86aa7591514463c4930
---

# Model card: retail_demand_monthly.volume_change

_model `ridge`, primary metric `mae` (lower is better)_

## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_retail_volume_change`
- baseline fallback: `persistence`

## Intended use
- estimates the monthly change of the German retail volume
- target `target_retail_volume_change`, dataset `retail_demand_monthly`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- mae: ridge held-out 5.268; ridge validation 5.044; persistence held-out 8.221
- skill_primary: ridge held-out 0.3592
- skill_primary_ci_high: ridge held-out 0.498
- skill_primary_ci_low: ridge held-out 0.1608

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `persistence`: validation 8.709, held-out 8.221 on `mae`
