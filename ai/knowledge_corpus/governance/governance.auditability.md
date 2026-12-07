---
unit_id: governance.auditability
kind: governance
ecosystem: shared
source: []
version: 1
last_updated: '2026-10-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-10-07'
  approved_version: 1
  approved_content_hash: adc5bf9b8d0ec2cf10cc7b5a23352bde88d418442c98a4afbe00a4d33783cca5
---

# Governance: auditability

The tables `pipeline_watermarks` and `quality_audit_log` give run-level audit history for every layer transition.

Every AI tool call is written to the append-only `ai_tool_call_log`. A record holds `trace_id`, `timestamp`, `agent`, `mcp_server`, `tool_name`, `tool_version`, `definition_hash`, `argument_hash`, `arguments`, `result_status`, `error_code`, `row_count`, `duration_ms` and `retry_attempt`. The log is stored locally. It is not a live write to a database per request.

No external orchestration platform is used. A Databricks job keeps the run history of its own runs.
