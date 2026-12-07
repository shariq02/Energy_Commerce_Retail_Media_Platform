---
unit_id: pipeline.genomics_processing
kind: pipeline
ecosystem: genomics
source: []
version: 1
last_updated: '2026-12-07'
approval:
  status: pending
  approver: null
  approved_at: null
  approved_version: null
  approved_content_hash: null
---

# Pipeline: genomics processing

Genomics sources are staged with only the columns and rows that Silver reads. Bronze tables are in `genomics_bronze`.

Silver first builds every id, name, claim and interval of every entity. All other Silver tables build on this base. Then follow variants and scores, benchmarks and assays, relations and expression, facts and adverse event reports, trials, dependencies and protein structure, derived attributes and counts.

Gold is in `genomics_gold`: one profile table per entity type, relation records, structural variants, somatic sites, ClinVar class changes between snapshots, and typed tables for rows with many values per entity.

Analytics is in `genomics_analytics`. It computes ranks and counts and adds no new score: genes, diseases, genetic tests, a review queue of uncertain and conflicting variants, population frequencies and classification changes.

`entity_article_link` links a gene, drug or disease to a Wikipedia article with the same name, after a type check of the article lead.
