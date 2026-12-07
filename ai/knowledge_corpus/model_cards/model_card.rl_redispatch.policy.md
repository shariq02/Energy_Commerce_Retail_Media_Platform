---
unit_id: model_card.rl_redispatch.policy
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/rl_redispatch.policy.md
  sha256: de89e7a403cd83888e66010919d151b90b6e286002f5b4658c684d940c5c470e
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 1402c8afe0c64123ad0c3245144840557063f0e35e481a16dc0680a5e53ee6f4
---

# Model card: rl_redispatch.policy

_model `reward_weighted_gbt_lightgbm`, primary metric `action_agreement` (higher is better)_

## Decision
- decision: `approved_with_conditions`
- restriction: `offline_only`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R09

## Purpose and task
- paradigm: offline_rl; task type: policy
- target: `action_direction`
- baseline fallback: `majority_action`

## Intended use
- proposes the direction of a redispatch action; evaluated on logged data only
- target `action_direction`, dataset `rl_redispatch`
- restricted to offline only (see the conditions below)

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- action_agreement: reward_weighted_gbt_lightgbm held-out 0.6282; reward_weighted_gbt_lightgbm validation 0.6941; majority_action held-out 0.5428
- skill_primary: reward_weighted_gbt_lightgbm held-out 0.08542
- skill_primary_ci_high: reward_weighted_gbt_lightgbm held-out 0.1092
- skill_primary_ci_low: reward_weighted_gbt_lightgbm held-out 0.06467

## Flags
- none

## Conditions and known limits
- offline evidence only; operational feasibility is not shown

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `majority_action`: validation 0.527, held-out 0.5428 on `action_agreement`
