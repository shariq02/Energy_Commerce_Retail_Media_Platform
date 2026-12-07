---
unit_id: pipeline.idempotency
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
  approved_content_hash: 7b176cfdc7132462aa669ff2b9a82192954099ca4bcfcacea0149dc89e7e346f
---

# Pipeline: idempotency

No source is replayed as streaming events. Batch acquisition is safe to run again: a download or a Bronze load must not duplicate records. ClinVar Bronze appends a new snapshot and keeps the earlier ones.

Silver, Gold and Analytics notebooks write a deterministic full `overwrite`, so processing the same input again changes nothing. `source_record_id` is a deterministic natural key or a `sha2` composite. It is never `monotonically_increasing_id()`. The Delta command `RESTORE TABLE ... TO VERSION AS OF n` is printed before an overwrite.
