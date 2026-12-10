---
unit_id: contract.power_plant_list
kind: contract
ecosystem: energy
source:
- path: src/schemas/contracts/power_plant_list.yml
  sha256: 000d584f279640d072ef5fd6a15b01ed65689f71174f27075ef1a5f2e6ad1031
version: 2
last_updated: '2026-12-09'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-09'
  approved_version: 2
  approved_content_hash: 0c3293cda5adaab9d9558dda5fd0353876d94bd98704fb429cb132b0b459f889
---

# Contract: power_plant_list

Bundesnetzagentur Kraftwerksliste -- the register of German power plants above the ~10 MW net reporting threshold (plus aggregated small-plant rows and decommissioned plants), one quarterly snapshot. Includes a separate summary of expected conventional-capacity retirements 2026-2029 driven by the coal-exit law (KVBG) and grid-relevance provisions. Static one-time acquisition, public download, no auth.

Rule capacity_semantics_mw (power_plant_list): expression Bruttoleistung_MW / Nettonennleistung_MW / Grenzkraftwerk_Nettonennleistung_MW are interpreted as MEGAWATTS; severity info.

Rule german_comma_decimal (power_plant_list): expression every numeric column uses ',' as the decimal separator -- cast explicitly, quarantine parse failures; severity block.

Rule year_not_date (power_plant_list): expression Jahr_Inbetriebnahme / Jahr_Stilllegung are integer years -- cast to int, never to a timestamp; within-year ordering is not available; severity block.

Rule commissioning_before_decommissioning (power_plant_list): expression Jahr_Inbetriebnahme <= Jahr_Stilllegung where both present; severity warn.

Rule bundesland_out_of_set (power_plant_list): expression Bundesland should be one of the 16 German states; 'Nordsee' (offshore) and 'None' also occur; severity warn.

Rule mastr_link_is_subset (power_plant_list): expression EinheitMastrNummer links to mastr_einheiten_* for large plants only (~83% of rows carry an id, not unique) -- this is a reference / reconciliation relationship, NOT an identity join; aggregated small-plant rows have no id ; severity block.

Rule capacity_additions_footnote_rows (power_plant_list): expression power_plant_capacity_additions.energietraeger contains section headers, sub-total labels ('Insgesamt', 'davon aus 1. Ausschreibungsrunde') and multi-sentence legal footnote text ('(1) Es ist zu beachten, dass ...', '[2] Der zustaendige Uebertragungsnetzbetreiber ...') ingested as data rows, mixed with the ~5 real carrier values (Erdgas, Braunkohle, Batteriespeicher, Pumpspeicher, Abfall, ...) ; severity block.

Rule capacity_additions_is_projection (power_plant_list): expression power_plant_capacity_additions rows are revised projections -- model as a Silver planning/forecast fact, never merged into current-state plant attributes; severity block.
