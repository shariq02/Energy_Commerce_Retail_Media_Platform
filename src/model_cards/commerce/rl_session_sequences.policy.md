# Model card: rl_session_sequences.policy

_model `behaviour_cloning_gbt_lightgbm`, dataset `rl_session_sequences`, frozen version 84, primary metric `action_agreement` (higher is better). Generated: 2027-01-01T21:30Z_

## Decision

- decision: `approved_with_conditions`
- restriction: `offline_only`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02, R09, R10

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

## Data

- frame: 10178643 rows, columns 11, rows by partition {'test': 10178643}
- held-out read: partition test, frozen_delta_version 84, rows 10178643, groups 555162
- frame: 10143799 rows, columns 11, rows by partition {'validation': 10143799}

## Training

- model family: behaviour_cloning_gbt_lightgbm; MLflow run `82a0ed35c61e4f0eb8b6b5f1c758128b`
- parameters: {'row_fraction': 1.0}
- library versions: not recorded
- processor type: not recorded for the training and evaluation runs

## Metrics

| metric | behaviour_cloning_gbt_lightgbm held-out | behaviour_cloning_gbt_lightgbm validation | most_frequent_event held-out |
|---|---|---|---|
| action_agreement | 0.9433 | 0.9438 | 0.9428 |
| primary_change_relative | 0.0004567 |  | 0.0004422 |
| reward_weighted_agreement | 0.2959 | 0.2979 | 0 |
| reward_when_agree | 1.688 | 1.658 | 0 |
| reward_when_disagree | 66.85 | 65.62 | 94.1 |
| skill_primary | 0.000513 |  |  |
| skill_primary_ci_high | 0.000136 |  |  |
| skill_primary_ci_low | -0.001358 |  |  |

## Flags

- skill interval includes zero: interval -0.001358 to 0.000136

## Conditions and known limits

- skill interval -0.001358 to 0.000136 includes zero
- offline evidence only; operational feasibility is not shown

## Disclosures

- the held-out partition was read in at least 3 evaluation runs; the exact number of held-out reads is not recoverable; scores unchanged

## Revalidation trigger

- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback

- `most_frequent_event`: validation 0.9432, held-out 0.9428 on `action_agreement`
