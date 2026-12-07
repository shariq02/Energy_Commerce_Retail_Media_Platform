---
unit_id: governance.lineage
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
  approved_content_hash: a07dc2d6821f19bd0703274ec84fdeb1c4410a8c8155e11fb8582c8306890196
---

# Governance: lineage

Data flows from Source to Bronze, Silver, Gold and Analytics, then to a metric or a mart. ML datasets and models read from these layers. A serving layer for dashboards is a later step. The semantic layer and the governed model outputs feed the AI capability.

The `source_system` value traces every downstream row, mart and metric back to its origin. From Silver onward every lineage node also carries the `ecosystem` attribute. Bronze nodes carry no `ecosystem`. Lineage, ownership, cost and access reporting can be sliced per ecosystem.

GenAI-assisted engineering is not a data stage, so it is not part of the lineage.
