---
unit_id: model_card.honda_anomaly.anomaly
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/honda_anomaly.anomaly.md
  sha256: 569a24e528b56f26c9fcecf5cbce02fbe07113b35f1a5481958f453ee6ada1b7
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 94e7d427704299ca896167baa46202f8707a9e8ed285090fb940a78d7ede87f8
---

# Model card: honda_anomaly.anomaly

_model `forecast_residual_lightgbm`, primary metric `pr_auc` (higher is better)_

## Decision
- decision: `approved_with_conditions`
- restriction: `offline_only`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R09

## Purpose and task
- paradigm: unsupervised; task type: anomaly
- target: `injected_anomaly`
- baseline fallback: `seasonal_zscore`

## Intended use
- scores Honda site energy readings for anomalies; the evidence rests on injected anomalies
- target `injected_anomaly`, dataset `honda_anomaly`
- restricted to offline only (see the conditions below)

## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

## Primary metric
- pr_auc: forecast_residual_lightgbm held-out 0.5568; forecast_residual_lightgbm validation 0.6483; seasonal_zscore held-out 0.357
- skill_primary: forecast_residual_lightgbm held-out 0.1998
- skill_primary_ci_high: forecast_residual_lightgbm held-out 0.3062
- skill_primary_ci_low: forecast_residual_lightgbm held-out 0.08055

## Flags
- none

## Conditions and known limits
- offline evidence only; operational feasibility is not shown

## Disclosures
- none

## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

## Baseline fallback
- `seasonal_zscore`: validation 0.442, held-out 0.357 on `pr_auc`
