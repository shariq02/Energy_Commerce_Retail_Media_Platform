---
unit_id: model_card.survival.unit_lifetime
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/survival.unit_lifetime.md
  sha256: 710e680b0b8b87647e84c53030aaeb7100ba0559a0119082b5f84bf14708be43
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: cb70a3bf136e1646ea49f7eb3de1e3db9be7c437499e39e5167c288c619b8e5d
---

# Model card: survival.unit_lifetime

_model `boosted_cox_xgboost`, primary metric `concordance` (higher is better)_

## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R12

## Purpose and task
- paradigm: survival; task type: survival
- target: `target_duration_years`
- baseline fallback: `kaplan_meier`

## Intended use
- estimates the lifetime in years of a generation unit and its probability of still being in operation after 1, 3 and 5 years
- target `target_duration_years`, dataset `survival`

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- concordance: boosted_cox_xgboost held-out 0.9669; boosted_cox_xgboost validation 0.9687; kaplan_meier held-out 0.5031
- skill_primary: boosted_cox_xgboost held-out 0.4638
- skill_primary_ci_high: boosted_cox_xgboost held-out 0.4695
- skill_primary_ci_low: boosted_cox_xgboost held-out 0.4576

## Flags
- none

## Conditions and known limits
- 5-year calibration gap 0.000904 against 4.05e-05 for the baseline; predicted risk is less well calibrated than the baseline
- the number of events in the held-out partition was not recorded; the concordance and Brier scores rest on an unknown number of events
- revalidate on a new frozen dataset version, with the held-out event count recorded, before relying on the risk values

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `kaplan_meier`: validation 0.504, held-out 0.5031 on `concordance`
