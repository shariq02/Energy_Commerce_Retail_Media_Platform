---
unit_id: model_card.bias.bias
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/bias.bias.md
  sha256: 70383c6f2de56927075a3e00c18bdcdba8fcafb6cf21a2e1ef3c5dd2e922ee2e
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: c631c6a5617a3b98a3b235b97417cfbfbb1eaa59dec1f198c9e6bebc74169602
---

# Model card: bias.bias

_model `gbt_lightgbm`, primary metric `mae` (lower is better)_

## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R07, R11

## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_bias_mwh`
- baseline fallback: `zero_correction`

## Intended use
- estimates the bias of the published generation forecast in MWh, per forecast scope
- target `target_bias_mwh`, dataset `bias`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- mae: gbt_lightgbm held-out 1.657e+04; gbt_lightgbm validation 1.534e+04; zero_correction held-out 1.033e+05
- skill_primary: gbt_lightgbm held-out 0.8396
- skill_primary_ci_high: gbt_lightgbm held-out 0.852
- skill_primary_ci_low: gbt_lightgbm held-out 0.8269

## Flags
- none

## Conditions and known limits
- segments not approved: offshore_wind
- segments with positive skill but no uncertainty interval, conditional until an interval is recorded: onshore_wind (0.0273), other (0.97), photovoltaic (0.037), wind_and_photovoltaic (0.0256)

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `zero_correction`: validation 9.365e+04, held-out 1.033e+05 on `mae`
