---
unit_id: approval_rule.all_rules
kind: approval_rule
ecosystem: shared
source:
- path: databricks/models/_model_lib.py
  sha256: 9260c57ae43afbade9935a7c2451bc09241cb0ff611ccb0ce18ecbc5a65e6ab3
version: 1
last_updated: '2026-12-09'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-09'
  approved_version: 1
  approved_content_hash: 17a37236a21a61a270378bdaf61ebc873a4b3a6f669bd71374c6b0adffad1ef2
---

# Approval rules

Approval rule R01. Class: selection. Description: one approved model per task, chosen by the validation rank; the baseline stays as fallback

Approval rule R02. Class: conditional. Description: skill interval includes zero

Approval rule R03. Class: blocking. Description: skill interval wholly below zero

Approval rule R04. Class: conditional. Description: validation-to-evaluated degradation above the limit Parameters: degradation_relative 0.2.

Approval rule R05. Class: blocking. Description: evidence floor per task and per metric tier Parameters: min_rows 30, min_blocks 5.

Approval rule R06. Class: restriction. Description: no ground truth: diagnostic use only

Approval rule R07. Class: segment. Description: a segment with negative skill is not approved

Approval rule R08. Class: conditional. Description: 80% interval coverage outside the tolerance Parameters: coverage_target 0.8, coverage_tolerance 0.1.

Approval rule R09. Class: restriction. Description: offline evidence only (offline reinforcement learning, injected anomalies)

Approval rule R10. Class: disclosure. Description: held-out partition read in more than one evaluation run; the exact read count is not recoverable and the card states the minimum number of runs

Approval rule R11. Class: conditional. Description: segment with positive skill but no uncertainty interval

Approval rule R12. Class: conditional. Description: task-specific limits: survival calibration gap, unrecorded held-out event count and revalidation

Approval rule R15. Class: blocking. Description: near-perfect primary metric on validation or held-out: the score points to a label proxy among the inputs; not approved until the inputs are checked
