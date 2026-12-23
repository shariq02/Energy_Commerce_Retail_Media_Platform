---
unit_id: contract.redispatch
kind: contract
ecosystem: energy
source:
- path: src/schemas/contracts/redispatch.yml
  sha256: 99e2b9a9b512cfcc410bde881c833587a281acfd4d04fe495530fc8a8571e9cc
version: 2
last_updated: '2026-12-09'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-09'
  approved_version: 2
  approved_content_hash: caa70590f7c040da6e6dd1d851b7eb5a2b3805082414e6f6a3a93b9356e18543
---

# Contract: redispatch

German transmission-grid redispatch and countertrade measures -- each row is one instructed change to a generation unit's active-power feed-in to relieve a grid congestion or voltage problem. Static one-time acquisition. The acquired window is 2013-04 .. 2020-12, i.e. the OLD reporting regime BEFORE the NABEG 2.0 / Redispatch 2.0 switch of October 2021 -- this extract does not describe current redispatch practice.

Rule no_source_key_dedupe (redispatch): expression no measure id in the source; 568 exact full-row duplicates -- de-duplicate with distinct() at Silver before counting measures; severity block.

Rule german_date_and_decimal (redispatch): expression BEGINN_DATUM / ENDE_DATUM are dd.MM.yyyy; MW / MWh columns use the German comma decimal -- parse explicitly, quarantine failures; severity block.

Rule time_columns_text (redispatch): expression BEGINN_UHRZEIT / ENDE_UHRZEIT are text time-of-day strings -- combine with the matching *_DATUM and convert Europe/Berlin -> UTC at Silver; severity block.

Rule start_before_end (redispatch): expression combined start timestamp <= combined end timestamp; severity warn.

Rule mean_le_max_power (redispatch): expression MITTLERE_LEISTUNG_MW <= MAXIMALE_LEISTUNG_MW; severity warn.

Rule work_identity_unverifiable (redispatch): expression GESAMTE_ARBEIT_MWH ~ mean power x duration could not be checked (0/0 rows) -- documented limitation, no rule enforced; severity info.

Rule collinear_measures (redispatch): expression MITTLERE_LEISTUNG_MW, MAXIMALE_LEISTUNG_MW and GESAMTE_ARBEIT_MWH are near-collinear -- do not use all three as independent features; severity info.

Rule post_event_columns (redispatch): expression ENDE_DATUM / ENDE_UHRZEIT / GESAMTE_ARBEIT_MWH are known only after the measure -- never features for predicting whether/when a measure starts; severity warn.

Rule drop_constants (redispatch): expression coverage_regime / ZEITZONE_VON / ZEITZONE_BIS are constant -- drop at Silver (a mixed-regime future extract would make coverage_regime a process feature); severity warn.

Rule pre_redispatch_2_0_only (redispatch): expression the acquired window is 2013-2020, the OLD reporting regime -- any model must carry a regime indicator and must not assume continuity with post-2021 redispatch; severity block.

Rule affected_plant_is_free_text (redispatch): expression BETROFFENE_ANLAGE is a free-text name -- linking to power_plant_list / MaStR is a Silver fuzzy-match with its own match rate, never a keyed join; severity block.

Rule requesting_tso_combinations (redispatch): expression ANFORDERNDER_UENB values may be '&'-joined TSO combinations -- split to a list at Silver before any per-TSO aggregation; severity warn.
