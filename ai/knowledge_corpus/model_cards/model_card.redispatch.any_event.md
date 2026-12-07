---
unit_id: model_card.redispatch.any_event
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/redispatch.any_event.md
  sha256: 6b094490db80da0a2dc6f2bb677e5bf00ba7eec8002473214ccbe21ddedb9f5f
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: f693600289f97d2b8e35f75558738677aee738675b328fd59fa78ca892f14152
---

# Model card: redispatch.any_event

_model `logistic`, primary metric `pr_auc` (higher is better)_

## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_any_event`
- baseline fallback: `base_rate`

## Intended use
- estimates the probability that a redispatch event occurs
- target `target_any_event`, dataset `redispatch`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: logistic held-out 0.8976; logistic validation 0.8828; base_rate held-out 0.7008
- skill_primary: logistic held-out 0.1968
- skill_primary_ci_high: logistic held-out 0.2368
- skill_primary_ci_low: logistic held-out 0.1514

## Flags
- none

## Conditions and known limits
- none

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `base_rate`: validation 0.6749, held-out 0.7008 on `pr_auc`
