---
unit_id: model_card.rl_pumped_storage.policy
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/rl_pumped_storage.policy.md
  sha256: ee82fc1d3b1d96abe50b28ab625bbaeb4cd46e53dfb4003aa26c2ec2feafe72f
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 05fa7d922c0e2c62c06683bddd13d5583a52102d1a5fd25e682e39307e0d49ad
---

# Model card: rl_pumped_storage.policy

_model `conservative_q`, primary metric `reward_timing` (higher is better)_

## Decision
- decision: `approved_with_conditions`
- restriction: `offline_only`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R09

## Purpose and task
- paradigm: offline_rl; task type: policy
- target: `action_net_mwh`
- baseline fallback: `rule_policy`

## Intended use
- proposes the net pumped-storage action in MWh; evaluated on logged data only
- target `action_net_mwh`, dataset `rl_pumped_storage`
- restricted to offline only (see the conditions below)

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- reward_timing: conservative_q held-out 5.264e+04; conservative_q validation 3.049e+04; rule_policy held-out 4.906e+04
- skill_primary: conservative_q held-out 3577
- skill_primary_ci_high: conservative_q held-out 4859
- skill_primary_ci_low: conservative_q held-out 2387

## Flags
- none

## Conditions and known limits
- offline evidence only; operational feasibility is not shown
- net energy per episode 4.993e+04 for the policy against 1.302e+04 in the logged data

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `rule_policy`: validation 1.182e+04, held-out 4.906e+04 on `reward_timing`
