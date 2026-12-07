---
unit_id: model_card.trial_termination.terminated
kind: model_card
ecosystem: genomics
source:
- path: src/model_cards/genomics/trial_termination.terminated.md
  sha256: 599732746316b154d44f818ddb6ed0f10a60c7c1f1c0dbc1852e9489c70ed88c
version: 1
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 1
  approved_content_hash: e88e06ea8717d9a1d42fbb40a162d05d75494b199ae6f424887183fa90f467b1
---

# Model card: trial_termination.terminated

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
- target: `target_is_terminated`
- baseline fallback: `base_rate`

## Intended use
- estimates the probability that a clinical trial ends terminated
- target `target_is_terminated`, dataset `trial_termination`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: gbt_lightgbm held-out 0.4546; gbt_lightgbm validation 0.4148; base_rate held-out 0.09651
- skill_primary: gbt_lightgbm held-out 0.3581
- skill_primary_ci_high: gbt_lightgbm held-out 0.3734
- skill_primary_ci_low: gbt_lightgbm held-out 0.3415

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.1065, held-out 0.09651 on `pr_auc`
