---
unit_id: pipeline.processing_layers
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
  approved_content_hash: 0d6050049792fef2dd80c31f1211365221b5d11f4d37f4afcf24016002530de5
---

# Pipeline: processing layers in Databricks

One chain runs in Databricks: Bronze, Silver, Gold, Analytics. There is no second input path.

- `bronze/`: the loaders and the merge of part tables.
- `silver/`: cleaned, typed and flat tables with English names. A Silver table has no nested column.
- `gold/`: the governed domain model, in `energy_gold`, `commerce_gold`, `genomics_gold` and `shared_conformed`. Gold uses tables, not views.
- `analytics/`: marts in `energy_analytics`, `commerce_analytics` and `genomics_analytics`.
- `ml/` and `models/`: ML datasets, then training, evaluation, approval and monitoring of models.
- `eda/`: exploration notebooks. `knowledge/`: the knowledge tables and vectors.
- `setup/` and `utility/`: schemas and Volumes, retirement of layers and the catalog inventory.
