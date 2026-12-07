---
unit_id: pipeline.idempotency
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
  approved_content_hash: 30573f9614d6add97a21d8ec048cc00820bd6a3e8f8835addfa584ab2b992945
---

# Pipeline: idempotency

No source is replayed as streaming events. Batch acquisition is safe to run again: a download or a Bronze load must not duplicate records. ClinVar Bronze appends a new snapshot and keeps the earlier ones.

Silver, Gold and Analytics notebooks write a deterministic full `overwrite`, so processing the same input again changes nothing. `source_record_id` is a deterministic natural key or a `sha2` composite. It is never `monotonically_increasing_id()`. The Delta command `RESTORE TABLE ... TO VERSION AS OF n` is printed before an overwrite.
