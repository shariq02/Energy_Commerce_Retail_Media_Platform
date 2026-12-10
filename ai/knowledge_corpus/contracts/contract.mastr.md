---
unit_id: contract.mastr
kind: contract
ecosystem: energy
source:
- path: src/schemas/contracts/mastr.yml
  sha256: 7915e7d082f08f934c209ddc600fee27251fb900b647d5ab1017ada013f8d04c
version: 3
last_updated: '2026-12-09'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-09'
  approved_version: 3
  approved_content_hash: dfc5bf89162a2fec337ad51e9e34f9ec61a9a43f4bb37b60f639de09cf5c5a2d
---

# Contract: mastr

The Bundesnetzagentur Marktstammdatenregister -- the complete legal register of the German electricity (and gas) market: every generation unit, its EEG / KWK support and its authorisation, the market actors, the grid connection topology, and MaStR's own change history and code catalogs. A single Gesamtdatenexport snapshot. Static one-time acquisition, public download, no auth. The solar, storage and gas object types were staged in a second pass from the same export (the 'partial-scope' orphan rates below were measured before that pass).

Rule unit_key_unique (mastr): expression EinheitMastrNummer is unique in every einheiten_* table; EegMaStRNummer / KwkMastrNummer / GenMastrNummer unique in their own table (ertuechtigungen.Id unique, EegMastrNummer 87%); severity block.

Rule no_full_row_duplicates (mastr): expression 0 exact full-row duplicates in all 28 tables; severity block.

Rule capacity_unit_kw (mastr): expression Bruttoleistung / Nettonennleistung / InstallierteLeistung / ThermischeNutzleistung / ElektrischeKwkLeistung are interpreted as kW; severity info.

Rule catalog_reconciliation (mastr): expression every coded column must reconcile against mastr_katalogwerte -- scoped to a category where the column name matches a mastr_katalogkategorien.Name, global value-id membership otherwise. Unknown code = quarantine class. ; severity block.

Rule bundesland_codes_1400_1416 (mastr): expression Bundesland codes 1400-1416 appear on einheiten_* rows but are not in katalogwerte category 'Land' -- likely Regierungsbezirk-level codes; document, do not drop; severity warn.

Rule catalog_vintage_pinned (mastr): expression the MaStR catalog release must be pinned -- a code decoded against the wrong vintage is a silent label error; severity block.

Rule dates_europe_berlin (mastr): expression all date columns are Europe/Berlin wall-clock -- convert to UTC on a documented rule; parse with an explicit multi-format list, quarantine failures and sentinel dates (Datum = 1900-01-02, BiogasDatumInanspruchnahmeFlexiPraemie pre-2007); severity block.

Rule milestone_vs_registration_ordering (mastr): expression commissioning / effective dates may legitimately precede Registrierungsdatum (migrated + backdated records); a small fraction post-date it -- flag, do not delete; severity warn.

Rule forward_dated_commissioning_ok (mastr): expression GeplantesInbetriebnahmedatum and future Inbetriebnahmedatum values are legitimate planned dates -- a column is 'known' only up to its own value (point-in-time); severity info.

Rule unit_to_support_cardinality (mastr): expression EEG (anlagen_eeg_*) and KWK (anlagen_kwk) are 1:1 with a unit; einheiten_genehmigung is ~1:1 (5% orphan); ertuechtigungen is 1:N. Use the confirmed cardinality (profiling section 06) with a LEFT join and an unmatched flag -- never an assumed 1:1 that multiplies unit attributes. ; severity block.

Rule genehmigung_orphans (mastr): expression 1871/37722 GenMastrNummer keys (5.0%) resolve to no live unit -- LEFT join + unmatched flag; treat the rate as a data-quality signal; severity warn.

Rule partial_scope_orphans_expected (mastr): expression high orphan rates on ertuechtigungen.EegMastrNummer (55%) and einheiten_aenderung_netzbetreiberzuordnungen.EinheitMastrNummer (96%) are EXPECTED -- solar / storage object types are deferred from staging in this snapshot. Do NOT treat these as key mismatches. ; severity info.

Rule deletion_logs_are_disjoint (mastr): expression geloeschte_deaktivierte_einheiten / _marktakteure are DISJOINT from the live tables by design (match rate 0.0) -- join only to confirm an entity has departed; they are the survivorship record the live tables omit ; severity block.

Rule change_logs_append_only (mastr): expression geloeschte_deaktivierte_* and einheiten_aenderung_netzbetreiberzuordnungen are append-only event logs -> model as Silver change/event facts, never overwrite the current-state unit / actor tables with them ; severity block.

Rule netz_fanout_risk (mastr): expression netzanschlusspunkte.NetzMaStRNummer -> netze has max fan-out 630081 -- a naive join explodes; aggregate or scope first; severity block.

Rule lokationen_link_arrays (mastr): expression mastr_lokationen.VerknuepfteEinheitenMaStRNummern (up to 1806 entries) and NetzanschlusspunkteMaStRNummern must be split/exploded into proper M:N bridge tables at Silver before any join; also anlagen_eeg_*.VerknuepfteEinheitenMaStRNummern, einheiten_verbrennung.MastrNummernKombibetrieb, anlagen_eeg_wasser.ErtuechtigungIds, netze.Bilanzierungsgebiete ; severity block.

Rule marktakteure_natural_persons (mastr): expression 95% of mastr_marktakteure are natural persons (Personenart 518) with name/address columns null by design -- absence is privacy suppression, not missing data ; severity info.

Rule no_validity_windows_in_dimensions (mastr): expression marktakteure / netze / lokationen / netzanschlusspunkte are current-state snapshots with no validity windows -- a point-in-time operator assignment must come from einheiten_aenderung_netzbetreiberzuordnungen, not a static join ; severity warn.

Rule einheiten_verbrennung_bruttoleistung_thousandths (mastr): expression einheiten_verbrennung.Bruttoleistung observed min 0.001 kW -- plausible micro-generators; keep, do not treat sub-1-kW as a decimal error; severity info.
