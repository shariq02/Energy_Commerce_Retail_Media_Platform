# Layer retirement plan

_Generated: 2026-12-21T20:03Z_

Switches: tables and views True, Volumes False, schemas False

## Schemas to drop

| layer | schema | tables | views | volumes | decision |
|---|---|---|---|---|---|
| bronze (energy and commerce) | bronze | 38 | 0 | 0 | drop |
| genomics bronze | genomics_bronze | 85 | 0 | 0 | drop |

## Successor check

| layer | successor schema | tables | problem | passes |
|---|---|---|---|---|

## Bronze tables and their folders

| schema | table | ecosystem | table rows | folder rows | decision |
|---|---|---|---|---|---|
| bronze | dwd_device_instrument | energy | 4043 | 4043 | already exported |
| bronze | dwd_measurement | energy | 177440391 | 177440391 | already exported |
| bronze | dwd_missing_value_periods | energy | 5902309 | 5902309 | already exported |
| bronze | dwd_parameter_unit | energy | 5511 | 5511 | already exported |
| bronze | dwd_station_geography | energy | 228 | 228 | already exported |
| bronze | dwd_station_name_history | energy | 106 | 106 | already exported |
| bronze | energy_charts_physical_flows | energy | 853584 | 853584 | already exported |
| bronze | entsoe_observatory_zone_daily | energy | 58873 | 58873 | already exported |
| bronze | era5_wind_100m_daily | energy | 409170 | 409170 | already exported |
| bronze | eurostat_retail_trade | commerce | 105 | 105 | already exported |
| bronze | ga4_events | commerce | 779485 | 779485 | already exported |
| bronze | honda_iot_meter | energy | 20507677 | 20507677 | already exported |
| bronze | honda_iot_weather | energy | 3419507 | 3419507 | already exported |
| bronze | mastr_anlagen_eeg | energy | 9244933 | 9244933 | already exported |
| bronze | mastr_anlagen_kwk | energy | 92514 | 92514 | already exported |
| bronze | mastr_anlagen_speicher | energy | 2774446 | 2774446 | already exported |
| bronze | mastr_bilanzierungsgebiete | energy | 1118 | 1118 | already exported |
| bronze | mastr_code_lookup | energy | 1789 | 1789 | already exported |
| bronze | mastr_einheiten | energy | 9407161 | 9407161 | already exported |
| bronze | mastr_einheiten_aenderung_netzbetreiberzuordnungen | energy | 226405 | 226405 | already exported |
| bronze | mastr_einheiten_genehmigung | energy | 37722 | 37722 | already exported |
| bronze | mastr_ertuechtigungen | energy | 1681 | 1681 | already exported |
| bronze | mastr_geloeschte_deaktivierte_einheiten | energy | 244295 | 244295 | already exported |
| bronze | mastr_geloeschte_deaktivierte_marktakteure | energy | 285315 | 285315 | already exported |
| bronze | mastr_katalogkategorien | energy | 123 | 123 | already exported |
| bronze | mastr_lokationen | energy | 6776394 | 6776394 | already exported |
| bronze | mastr_marktakteure | energy | 5616357 | 5616357 | already exported |
| bronze | mastr_marktakteure_und_rollen | energy | 15689 | 15689 | already exported |
| bronze | mastr_netzanschlusspunkte | energy | 5867232 | 5867232 | already exported |
| bronze | mastr_netze | energy | 1740 | 1740 | already exported |
| bronze | power_plant_capacity_additions | energy | 17 | 17 | already exported |
| bronze | power_plant_list | energy | 2613 | 2613 | already exported |
| bronze | redispatch_measures | energy | 40118 | 40118 | already exported |
| bronze | rees46_events | commerce | 109950743 | 109950743 | already exported |
| bronze | smard_balancing_energy | energy | 71136 | 71136 | already exported |
| bronze | smard_commercial_exchanges | energy | 71136 | 71136 | already exported |
| bronze | smard_energy_timeseries | energy | 1657760 | 1657760 | already exported |
| bronze | vg250_municipality_point | energy | 10949 | 10949 | already exported |
| genomics_bronze | aact_browse_terms | genomics | 7015864 | 7015864 | already exported |
| genomics_bronze | aact_eligibilities | genomics | 611552 | 611552 | already exported |
| genomics_bronze | aact_interventions | genomics | 1036427 | 1036427 | already exported |
| genomics_bronze | aact_studies | genomics | 612543 | 612543 | already exported |
| genomics_bronze | aact_study_terms | genomics | 2765665 | 2765665 | already exported |
| genomics_bronze | acmg_secondary_findings_genes | genomics | 94 | 94 | already exported |
| genomics_bronze | alphafold_residue_confidence | genomics | 15088388 | 15088388 | already exported |
| genomics_bronze | alphamissense_variant_scores | genomics | 2534806 | 2534806 | already exported |
| genomics_bronze | biogrid_interactions | genomics | 1441421 | 1441421 | already exported |
| genomics_bronze | cadd_scores | genomics | 9230587 | 9230587 | already exported |
| genomics_bronze | chembl_compounds | genomics | 2897819 | 2897819 | already exported |
| genomics_bronze | chembl_uniprot_mapping | genomics | 17257 | 17257 | already exported |
| genomics_bronze | clingen_dosage_sensitivity | genomics | 1539 | 1539 | already exported |
| genomics_bronze | clingen_gene_validity | genomics | 3717 | 3717 | already exported |
| genomics_bronze | clinvar_variant_position_grch37 | genomics | 4696816 | 4696816 | already exported |
| genomics_bronze | clinvar_variant_summary | genomics | 23468593 | 23468593 | already exported |
| genomics_bronze | clinvar_variation_allele | genomics | 4694205 | 4694205 | already exported |
| genomics_bronze | collectri_regulons | genomics | 43175 | 43175 | already exported |
| genomics_bronze | cpic_pairs | genomics | 574 | 574 | already exported |
| genomics_bronze | dbvar_variants | genomics | 222568 | 222568 | already exported |
| genomics_bronze | ddinter_interactions | genomics | 222383 | 222383 | already exported |
| genomics_bronze | depmap_gene_effect | genomics | 25088674 | 25088674 | already exported |
| genomics_bronze | depmap_models | genomics | 2554 | 2554 | already exported |
| genomics_bronze | encode_ccre_registry | genomics | 2348854 | 2348854 | already exported |
| genomics_bronze | encode_enhancer_gene_links | genomics | 66102715 | 66102715 | already exported |
| genomics_bronze | ensembl_compara_homologues | genomics | 246152 | 246152 | already exported |
| genomics_bronze | faers_case_code | genomics | 3123990 | 3123990 | already exported |
| genomics_bronze | faers_demo | genomics | 4056792 | 4056792 | already exported |
| genomics_bronze | faers_drug | genomics | 18867948 | 18867948 | already exported |
| genomics_bronze | faers_indi | genomics | 11856495 | 11856495 | already exported |
| genomics_bronze | faers_reac | genomics | 14178184 | 14178184 | already exported |
| genomics_bronze | faers_ther | genomics | 4961879 | 4961879 | already exported |
| genomics_bronze | fda_pgx_biomarkers | genomics | 692 | 692 | already exported |
| genomics_bronze | gene_ages_consensus | genomics | 20331 | 20331 | already exported |
| genomics_bronze | genome_annotation | genomics | 7095945 | 7095945 | already exported |
| genomics_bronze | genome_sequence_chunk | genomics | 3103 | 3103 | already exported |
| genomics_bronze | gnomad_mtdna_variants | genomics | 18164 | 18164 | already exported |
| genomics_bronze | gnomad_variants | genomics | 2723660 | 2723660 | already exported |
| genomics_bronze | gtex_gene_median_tpm | genomics | 59033 | 59033 | already exported |
| genomics_bronze | gtr_test_condition_gene | genomics | 512630 | 512630 | already exported |
| genomics_bronze | hpo_genes_to_phenotype | genomics | 333983 | 333983 | already exported |
| genomics_bronze | hpo_phenotype_annotations | genomics | 286651 | 286651 | already exported |
| genomics_bronze | hpo_term_relations | genomics | 24436 | 24436 | already exported |
| genomics_bronze | hpo_terms | genomics | 20482 | 20482 | already exported |
| genomics_bronze | iedb_epitopes | genomics | 2910311 | 2910311 | already exported |
| genomics_bronze | iedb_mhc_ligands | genomics | 5777975 | 5777975 | already exported |
| genomics_bronze | long_range_benchmark_causal_eqtl | genomics | 97922 | 97922 | already exported |
| genomics_bronze | long_range_benchmark_pathogenic | genomics | 2361125 | 2361125 | already exported |
| genomics_bronze | maps_embeddings_metadata | genomics | 132565 | 132565 | already exported |
| genomics_bronze | medgen_concepts | genomics | 753372 | 753372 | already exported |
| genomics_bronze | medgen_relations | genomics | 1159163 | 1159163 | already exported |
| genomics_bronze | ncbi_gene_gene2refseq | genomics | 849265 | 849265 | already exported |
| genomics_bronze | ncbi_gene_gene_info | genomics | 193962 | 193962 | already exported |
| genomics_bronze | ncbi_gene_mim2gene_medgen | genomics | 28709 | 28709 | already exported |
| genomics_bronze | opentargets_association_direct | genomics | 14748313 | 14748313 | already exported |
| genomics_bronze | opentargets_disease | genomics | 45896 | 45896 | already exported |
| genomics_bronze | opentargets_drug_mechanism_of_action | genomics | 6092 | 6092 | already exported |
| genomics_bronze | opentargets_drug_molecule | genomics | 19170 | 19170 | already exported |
| genomics_bronze | opentargets_evidence_gwas_credible_sets | genomics | 3445546 | 3445546 | already exported |
| genomics_bronze | opentargets_target | genomics | 78733 | 78733 | already exported |
| genomics_bronze | pharmgkb_drugs | genomics | 3770 | 3770 | already exported |
| genomics_bronze | pharmgkb_genes | genomics | 25041 | 25041 | already exported |
| genomics_bronze | pharmgkb_relationships | genomics | 246714 | 246714 | already exported |
| genomics_bronze | pharmgkb_variants | genomics | 7692 | 7692 | already exported |
| genomics_bronze | proteingym_reference | genomics | 2621 | 2621 | already exported |
| genomics_bronze | proteingym_substitutions | genomics | 548557 | 548557 | already exported |
| genomics_bronze | reactome_pathway_mappings | genomics | 320280 | 320280 | already exported |
| genomics_bronze | reactome_pathway_relations | genomics | 2905 | 2905 | already exported |
| genomics_bronze | reactome_pathways | genomics | 2889 | 2889 | already exported |
| genomics_bronze | reference_small | genomics | 38255 | 38255 | already exported |
| genomics_bronze | spectralbio_variants | genomics | 867 | 867 | already exported |
| genomics_bronze | string_protein_aliases | genomics | 3889207 | 3889207 | already exported |
| genomics_bronze | string_protein_info | genomics | 19699 | 19699 | already exported |
| genomics_bronze | string_protein_links | genomics | 10826054 | 10826054 | already exported |
| genomics_bronze | tahoe_cell_line_metadata | genomics | 1000 | 1000 | already exported |
| genomics_bronze | tahoe_drug_metadata | genomics | 379 | 379 | already exported |
| genomics_bronze | tahoe_gene_metadata | genomics | 62710 | 62710 | already exported |
| genomics_bronze | tahoe_pseudobulk_differential_expression | genomics | 10772362 | 10772362 | already exported |
| genomics_bronze | tahoe_sample_metadata | genomics | 1344 | 1344 | already exported |
| genomics_bronze | tcga_mc3_somatic_mutations | genomics | 3600963 | 3600963 | already exported |
| genomics_bronze | thousand_genomes_variants | genomics | 544361 | 544361 | already exported |
| genomics_bronze | ucsc_conservation_100way | genomics | 8110308 | 8110308 | already exported |
| genomics_bronze | uniprot_entries | genomics | 20429 | 20429 | already exported |
| genomics_bronze | uniprot_features | genomics | 284172 | 284172 | already exported |
| genomics_bronze | variant_benchmark_sets | genomics | 12042448 | 12042448 | already exported |
