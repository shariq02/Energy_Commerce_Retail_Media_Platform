---
unit_id: pipeline.batch_ingestion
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
  approved_content_hash: 4082f5f188ca83e325cfbe8acc5c03d72150ddd22af845825e789856c928583c
---

# Pipeline: batch ingestion

One local command, a menu of the ecosystems and their sources, downloads and stages the sources. The list of sources, files and parsers is `scripts/download/sources.yml`. Most files are downloaded by the command. Some files are saved by hand first, for example the Honda IoT and REES46 files. GA4 is read from BigQuery.

Each source follows one path: download, parse, staged files in `data/staging/<source>/`, upload to the landing Volume in Unity Catalog, then the Bronze, Silver, Gold and Analytics notebooks. The command deletes a downloaded file after its parse, except a file that is marked to be kept.

Raw data is never uploaded directly. Only the staging output reaches Unity Catalog.
