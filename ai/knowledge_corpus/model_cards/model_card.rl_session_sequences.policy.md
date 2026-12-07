---
unit_id: model_card.rl_session_sequences.policy
kind: model_card
ecosystem: commerce
source:
- path: src/model_cards/commerce/rl_session_sequences.policy.md
  sha256: 20849692df8c6b42b4ea630529ecc74f15d9ba818cda7a6925a7a0d4a5443430
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 0e76cc37064152c431d0ce795e28a19c7bf1f5117f92135b45cbe37064c67791
---

# Model card: rl_session_sequences.policy

_model `sequence_gru`, primary metric `action_agreement` (higher is better)_

## Decision
- decision: `approved_with_conditions`
- restriction: `offline_only`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02, R09

## Purpose and task
- paradigm: offline_rl; task type: policy
- target: `target_action_event_type`
- baseline fallback: `most_frequent_event`

## Intended use
- proposes the next event type of a session; evaluated on logged data only
- target `target_action_event_type`, dataset `rl_session_sequences`
- restricted to offline only (see the conditions below)

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- action_agreement: sequence_gru held-out 0.9439; sequence_gru validation 0.9446; most_frequent_event held-out 0.9433
- skill_primary: sequence_gru held-out 0.0006604
- skill_primary_ci_high: sequence_gru held-out 0.003618
- skill_primary_ci_low: sequence_gru held-out -0.0004193

## Flags
- skill interval includes zero: interval -0.0004193 to 0.003618

## Conditions and known limits
- skill interval -0.0004193 to 0.003618 includes zero
- offline evidence only; operational feasibility is not shown

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `most_frequent_event`: validation 0.9442, held-out 0.9433 on `action_agreement`
