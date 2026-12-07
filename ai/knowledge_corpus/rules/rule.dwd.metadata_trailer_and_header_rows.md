---
unit_id: rule.dwd.metadata_trailer_and_header_rows
kind: rule
ecosystem: energy
source:
- path: src/schemas/contracts/dwd.yml
  sha256: 9cefcd0388be0ccae6fcac58f48078ad2ac9daabf39c354cfc1a22c0512822fe
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 816af841a25cfd320745065fb939ba94cc57031ee1868fc4c65ad138924798c0
---

# Rule: metadata_trailer_and_header_rows (dwd)

**Expression:** dwd_station_name_history, dwd_device_instrument and dwd_parameter_unit carry parser-trailer rows ('generiert: ... Deutscher Wetterdienst'), and station_name_history additionally carries a spurious 'Stations_ID' header row and parameter_unit a 'Legende:' row. NB02 detects these; the DWD parser (scripts/ingestion/_energy_commerce_formats.py) does not yet strip them.

**Severity:** block
