---
unit_id: metric.site_energy_consumption
kind: metric
ecosystem: energy
source:
- path: src/schemas/mappings/analytics_rules.yml
  sha256: 1dc56d3602e9148bf794d72b2b8afeab0a9e37973f16a585fbb751f14719e2a3
version: 2
last_updated: '2026-12-07'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-07'
  approved_version: 2
  approved_content_hash: 45c444fd9338271883ee294f4d10d030c97bf1eb58a93ca971643640331cdec3
---

# Metric: site_energy_consumption

**Definition:** Daily site energy flow per subsystem/channel, additive readings only.

**Grain:** location_key x local_date x subsystem x channel x resolution_seconds
