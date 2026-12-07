---
unit_id: governance.data_quality_gates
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
  approved_content_hash: 3c033fa8083b6e6022d4345e8f36cce528119e2dc423395ef10d1da6803ca6c7
---

# Governance: data quality gates

Quality is enforced inside the notebooks of each layer. Every result is a row of `quality_audit_log` with a status such as PASS, WARN or FAIL. In Gold and in the later layers a failed `check` stops the notebook. There is no separate quality step.

- Bronze: row checks of each loaded table; the files of a source are removed only after all of its tables pass.
- Silver: contract enforcement; a field-class check on every column (an unclassified column warns and does not block the write); quarantine of unknown codes, failed parses and conflicting keys. Quarantined values are kept with a reason.
- Gold and Analytics: grain and point-in-time checks.
- ML datasets: leakage checks and a gate notebook.
- Models: approval rules decide which model may be used.

The shared `quality` schema holds `quality_audit_log`, `pipeline_watermarks`, `quarantine` and `field_class_registry` for every layer and ecosystem. Failure detection is after the fact: the operator reads these tables. There is no live alerting.
