---
unit_id: pipeline.execution_model
kind: pipeline
ecosystem: shared
source: []
version: 1
last_updated: '2026-10-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-10-07'
  approved_version: 1
  approved_content_hash: 5e7c3d54dfe57e4ec5133bf9e5e189025cd81fd73203e1c4ddbe6a3dbd84fb9e
---

# Pipeline: execution model

No external orchestration platform is used. The operator runs the local scripts and the Databricks notebooks in the required order. A Databricks job can group notebooks into one run.

Rerun safety and the layer gates belong to the notebooks and to the `quality` schema (`pipeline_watermarks` and `quality_audit_log`). They do not belong to an external scheduler.
