---
unit_id: pipeline.batch_ingestion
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
  approved_content_hash: 915e6243d8347f6daad854989e5c59c0679cf39d37e8ed3c9d9274f521ff8f95
---

# Pipeline: batch ingestion

One local command, a menu of the ecosystems and their sources, downloads and stages the sources. The list of sources, files and parsers is `scripts/download/sources.yml`. Most files are downloaded by the command. Some files are saved by hand first, for example the Honda IoT and REES46 files. GA4 is read from BigQuery.

Each source follows one path: download, parse, staged files in `data/staging/<source>/`, upload to the landing Volume in Unity Catalog, then the Bronze, Silver, Gold and Analytics notebooks. The command deletes a downloaded file after its parse, except a file that is marked to be kept.

Raw data is never uploaded directly. Only the staging output reaches Unity Catalog.
