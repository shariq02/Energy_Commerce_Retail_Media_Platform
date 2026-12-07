---
unit_id: pipeline.bronze_architecture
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
  approved_content_hash: 8339f6c16a842d0a1603fb86c7d0611d57d18c440fd9f44b39f1eef29c1207da
---

# Pipeline: Bronze architecture and logical datasets

A logical dataset is not a physical file. One logical dataset can span many staging files. Chunking exists only for upload. It never changes dataset boundaries.

Bronze rules:
1. One loader notebook handles the energy and commerce sources. One loader notebook handles the genomics sources.
2. One source folder of the landing Volume is one run.
3. Energy and commerce tables are in the `bronze` schema. Genomics tables are in `genomics_bronze`.
4. Datasets of one merge group go into one table with a discriminator column. The merge list is `bronze_merges.yml`.
5. The loader removes the files of a source only after all of its tables pass their checks.

ClinVar keeps the snapshots already loaded and appends the new ones. The four Samples datasets have no Bronze tables.
