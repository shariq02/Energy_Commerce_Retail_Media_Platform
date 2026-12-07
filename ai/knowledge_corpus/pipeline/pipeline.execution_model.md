---
unit_id: pipeline.execution_model
kind: pipeline
ecosystem: shared
source: []
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 8de3ff37b05ca048e8ca855db57f010f2751b49f1aac3e50bb0d7e55a105034c
---

# Pipeline: execution model

No external orchestration platform is used. The operator runs the local scripts and the Databricks notebooks in the required order. A Databricks job can group notebooks into one run.

Rerun safety and the layer gates belong to the notebooks and to the `quality` schema (`pipeline_watermarks` and `quality_audit_log`). They do not belong to an external scheduler.
