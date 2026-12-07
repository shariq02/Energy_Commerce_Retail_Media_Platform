---
unit_id: governance.auditability
kind: governance
ecosystem: shared
source: []
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 45299415debefcd86287d67328f8a0522de2befe88d3cc7be2c91ca27993f387
---

# Governance: auditability

The tables `pipeline_watermarks` and `quality_audit_log` give run-level audit history for every layer transition.

Every AI tool call is written to the append-only `ai_tool_call_log`. A record holds `trace_id`, `timestamp`, `agent`, `mcp_server`, `tool_name`, `tool_version`, `definition_hash`, `argument_hash`, `arguments`, `result_status`, `error_code`, `row_count`, `duration_ms` and `retry_attempt`. The log is stored locally. It is not a live write to a database per request.

No external orchestration platform is used. A Databricks job keeps the run history of its own runs.
