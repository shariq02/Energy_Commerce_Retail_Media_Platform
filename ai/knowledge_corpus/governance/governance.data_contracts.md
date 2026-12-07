---
unit_id: governance.data_contracts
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
  approved_content_hash: 1e1c5b1e89d485fbcd63ba05b8ddab8b2ca9f1734f05a9b229a51c2c7a7c4db9
---

# Governance: data contracts and schema evolution

A data contract defines the expected schema and types, the required and optional fields, the null and range constraints, and the expected update frequency of a source. Eight energy and commerce sources have a contract file: SMARD, DWD, MaStR, the power plant list, redispatch, Honda IoT, REES46 and GA4. The other sources have no contract file.

The derived field `ecosystem` is assigned at the Silver boundary from a governed map of source system to ecosystem. The allowed values are `energy`, `commerce` and `genomics`. A change to the map is a recorded decision.

A contract violation blocks the matching Silver build.

Most sources are static, one-time acquisitions. The download command fetches a scripted source again, and it stages a recorded source again only after a yes. If a source changes shape, profiling detects it and the contract version is raised. A change is a new contract version and a regenerated table. It is never a parallel `_v2` table.
