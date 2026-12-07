---
unit_id: pipeline.processing_layers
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
  approved_content_hash: 9212d4811dd976bb2de56ef393c543a23a01aba3f255f08532f07a217f46e9c0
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
