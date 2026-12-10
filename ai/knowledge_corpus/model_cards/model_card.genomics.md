---
unit_id: model_card.genomics
kind: model_card
ecosystem: genomics
source:
- path: src/model_cards/genomics/allele_frequency.frequency.md
  sha256: ffc3bcb5fa6cbeb777dd98ad7e9fdedc5f42d9dcd6109ff2345da0c92dd9d1d2
- path: src/model_cards/genomics/benchmark_causal_eqtl.label.md
  sha256: b17cb7c4bd3de8839fa121ba1deca4dd77d888af8007cb19db75b4847d3b22b6
- path: src/model_cards/genomics/benchmark_clinvar_vs_benign.label.md
  sha256: 7cba4bc236e1b51ca0864e3c8c4440f4892095445db71f418184b8269bf9a961
- path: src/model_cards/genomics/benchmark_gnomad_balanced.label.md
  sha256: 00db10b1bc1397542679e26a8b374bf24e8da2c84eb7da2f7de0ad2f9e38ad11
- path: src/model_cards/genomics/benchmark_maps.label.md
  sha256: 290104317111008af82743e4332e1fede2e6b659e0f2bc98ba02185c07e4a9fa
- path: src/model_cards/genomics/benchmark_pathogenic_coding.label.md
  sha256: 90c7ecbcf216667f44204bf037a1b899d95a95a3b8f3842217523e4210922845
- path: src/model_cards/genomics/benchmark_proteingym_clinical.label.md
  sha256: d7e3e4ec1932c6ade41188ce5fed8f571e6efc69fc166476dd3bfbb78397c100
- path: src/model_cards/genomics/clingen_validity.validity.md
  sha256: fd847c5b9078a5fd32fadbc30e7aa69903e4734afb5561f3d25a5204c630ace0
- path: src/model_cards/genomics/depmap_essentiality.essential.md
  sha256: a8bf93c2427e3301b11bdf475a2d3d1d2828fe76daddeeba2aac7e3035b7148e
- path: src/model_cards/genomics/dms_effect.damaging.md
  sha256: a7de353996cb5926d1c1e2367c13e13e53ccbb3bd4c956e06208ba01627e437d
- path: src/model_cards/genomics/gene_cancer_role.cancer_role.md
  sha256: 66dda77ea27e51dbedfb3ea9ef357088007bbe6352fd3445a33ba9a38a8d0e85
- path: src/model_cards/genomics/gene_disease_progression.strengthened.md
  sha256: 9c673a9cacdf8ce3b108640638caf6373cc79742554e938ba7f248014c9f5676
- path: src/model_cards/genomics/gene_pharmacogene.pharmacogene.md
  sha256: 35bf543784e22392bef3bb46ffd71e5717f5b67f785b912dcc248de4229d1381
- path: src/model_cards/genomics/gtex_expression.expression.md
  sha256: ce45550ccd33d7b06374306341460fac02b85694f82c0e8d93e3b5376d6af768
- path: src/model_cards/genomics/haploinsufficiency.haploinsufficient.md
  sha256: 2ad1aec1252069d7cca8529c9fdbd5f79f42a12a50721d779d0b14154f03ab48
- path: src/model_cards/genomics/trial_termination.terminated.md
  sha256: 599732746316b154d44f818ddb6ed0f10a60c7c1f1c0dbc1852e9489c70ed88c
- path: src/model_cards/genomics/variant_actionable_rare.actionable.md
  sha256: 92ecfaa52e3eeed95a3d37bb66fd90d47ef94ef643db6e81511ec37dfe3ccbbc
- path: src/model_cards/genomics/variant_carrier_screening.carrier.md
  sha256: 6b7014e5269e2592495bd19eebc07c8be06c8ea529c76bdd2c0aadf2b59b0e9c
- path: src/model_cards/genomics/variant_high_impact.high_impact.md
  sha256: e63ff444e6e81c60c2324cb7e91b882be585098029a7f79a50973d2734dd5e45
version: 1
last_updated: '2026-12-09'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-09'
  approved_version: 1
  approved_content_hash: a42e6b177622c2cc00d016c4ba5d74e41deade1f724968a04043c86cfa584e52
---

[allele_frequency.frequency] # Model card: allele_frequency.frequency

[allele_frequency.frequency] _model `gbt_lightgbm`, primary metric `mae` (lower is better)_

[allele_frequency.frequency] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[allele_frequency.frequency] ## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_log_allele_frequency`
- baseline fallback: `train_mean`

[allele_frequency.frequency] ## Intended use
- estimates the log10 of the population allele frequency of a variant
- target `target_log_allele_frequency`, dataset `allele_frequency`

[allele_frequency.frequency] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[allele_frequency.frequency] ## Primary metric
- mae: gbt_lightgbm held-out 0.4114; gbt_lightgbm validation 0.4205; train_mean held-out 0.8254
- skill_primary: gbt_lightgbm held-out 0.5016
- skill_primary_ci_high: gbt_lightgbm held-out 0.5151
- skill_primary_ci_low: gbt_lightgbm held-out 0.4919

[allele_frequency.frequency] ## Flags
- none

[allele_frequency.frequency] ## Conditions and known limits
- none

[allele_frequency.frequency] ## Disclosures
- none

[allele_frequency.frequency] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[allele_frequency.frequency] ## Baseline fallback
- `train_mean`: validation 0.838, held-out 0.8254 on `mae`

[benchmark_causal_eqtl.label] # Model card: benchmark_causal_eqtl.label

[benchmark_causal_eqtl.label] _model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

[benchmark_causal_eqtl.label] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[benchmark_causal_eqtl.label] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_label_integer`
- baseline fallback: `base_rate`

[benchmark_causal_eqtl.label] ## Intended use
- separates causal from non-causal expression variants on a benchmark set
- target `target_label_integer`, dataset `benchmark_causal_eqtl`

[benchmark_causal_eqtl.label] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[benchmark_causal_eqtl.label] ## Primary metric
- pr_auc: gbt_lightgbm held-out 0.6946; gbt_lightgbm validation 0.6901; base_rate held-out 0.5141
- skill_primary: gbt_lightgbm held-out 0.1805
- skill_primary_ci_high: gbt_lightgbm held-out 0.1909
- skill_primary_ci_low: gbt_lightgbm held-out 0.169

[benchmark_causal_eqtl.label] ## Flags
- none

[benchmark_causal_eqtl.label] ## Conditions and known limits
- none

[benchmark_causal_eqtl.label] ## Disclosures
- none

[benchmark_causal_eqtl.label] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[benchmark_causal_eqtl.label] ## Baseline fallback
- `base_rate`: validation 0.5307, held-out 0.5141 on `pr_auc`

[benchmark_clinvar_vs_benign.label] # Model card: benchmark_clinvar_vs_benign.label

[benchmark_clinvar_vs_benign.label] _model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

[benchmark_clinvar_vs_benign.label] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[benchmark_clinvar_vs_benign.label] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_label_integer`
- baseline fallback: `base_rate`

[benchmark_clinvar_vs_benign.label] ## Intended use
- separates ClinVar variants from benign variants on a benchmark set
- target `target_label_integer`, dataset `benchmark_clinvar_vs_benign`

[benchmark_clinvar_vs_benign.label] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[benchmark_clinvar_vs_benign.label] ## Primary metric
- pr_auc: gbt_lightgbm held-out 0.9089; gbt_lightgbm validation 0.9204; base_rate held-out 0.4339
- skill_primary: gbt_lightgbm held-out 0.475
- skill_primary_ci_high: gbt_lightgbm held-out 0.5065
- skill_primary_ci_low: gbt_lightgbm held-out 0.4323

[benchmark_clinvar_vs_benign.label] ## Flags
- none

[benchmark_clinvar_vs_benign.label] ## Conditions and known limits
- none

[benchmark_clinvar_vs_benign.label] ## Disclosures
- none

[benchmark_clinvar_vs_benign.label] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[benchmark_clinvar_vs_benign.label] ## Baseline fallback
- `base_rate`: validation 0.4667, held-out 0.4339 on `pr_auc`

[benchmark_gnomad_balanced.label] # Model card: benchmark_gnomad_balanced.label

[benchmark_gnomad_balanced.label] _model `logistic`, primary metric `pr_auc` (higher is better)_

[benchmark_gnomad_balanced.label] ## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02

[benchmark_gnomad_balanced.label] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_label_integer`
- baseline fallback: `base_rate`

[benchmark_gnomad_balanced.label] ## Intended use
- separates pathogenic from population variants on a balanced benchmark set
- target `target_label_integer`, dataset `benchmark_gnomad_balanced`

[benchmark_gnomad_balanced.label] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[benchmark_gnomad_balanced.label] ## Primary metric
- pr_auc: logistic held-out 0.4992; logistic validation 0.5; base_rate held-out 0.4992
- skill_primary: logistic held-out 0
- skill_primary_ci_high: logistic held-out 0
- skill_primary_ci_low: logistic held-out 0

[benchmark_gnomad_balanced.label] ## Flags
- skill interval includes zero: interval 0 to 0
- no skill over the baseline: skill 0
- constant predictions: prediction spread is zero

[benchmark_gnomad_balanced.label] ## Conditions and known limits
- skill interval 0 to 0 includes zero

[benchmark_gnomad_balanced.label] ## Disclosures
- none

[benchmark_gnomad_balanced.label] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[benchmark_gnomad_balanced.label] ## Baseline fallback
- `base_rate`: validation 0.5, held-out 0.4992 on `pr_auc`

[benchmark_maps.label] # Model card: benchmark_maps.label

[benchmark_maps.label] _model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

[benchmark_maps.label] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[benchmark_maps.label] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_label_integer`
- baseline fallback: `base_rate`

[benchmark_maps.label] ## Intended use
- scores variants on the MAPS benchmark set
- target `target_label_integer`, dataset `benchmark_maps`

[benchmark_maps.label] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[benchmark_maps.label] ## Primary metric
- pr_auc: gbt_lightgbm held-out 0.7576; gbt_lightgbm validation 0.7143; base_rate held-out 0.4851
- skill_primary: gbt_lightgbm held-out 0.2726
- skill_primary_ci_high: gbt_lightgbm held-out 0.2811
- skill_primary_ci_low: gbt_lightgbm held-out 0.2627

[benchmark_maps.label] ## Flags
- none

[benchmark_maps.label] ## Conditions and known limits
- none

[benchmark_maps.label] ## Disclosures
- none

[benchmark_maps.label] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[benchmark_maps.label] ## Baseline fallback
- `base_rate`: validation 0.3132, held-out 0.4851 on `pr_auc`

[benchmark_pathogenic_coding.label] # Model card: benchmark_pathogenic_coding.label

[benchmark_pathogenic_coding.label] _model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

[benchmark_pathogenic_coding.label] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[benchmark_pathogenic_coding.label] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_label_integer`
- baseline fallback: `base_rate`

[benchmark_pathogenic_coding.label] ## Intended use
- separates pathogenic from benign coding variants on a benchmark set
- target `target_label_integer`, dataset `benchmark_pathogenic_coding`

[benchmark_pathogenic_coding.label] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[benchmark_pathogenic_coding.label] ## Primary metric
- pr_auc: gbt_lightgbm held-out 0.9302; gbt_lightgbm validation 0.9489; base_rate held-out 0.4528
- skill_primary: gbt_lightgbm held-out 0.4773
- skill_primary_ci_high: gbt_lightgbm held-out 0.497
- skill_primary_ci_low: gbt_lightgbm held-out 0.4364

[benchmark_pathogenic_coding.label] ## Flags
- none

[benchmark_pathogenic_coding.label] ## Conditions and known limits
- none

[benchmark_pathogenic_coding.label] ## Disclosures
- none

[benchmark_pathogenic_coding.label] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[benchmark_pathogenic_coding.label] ## Baseline fallback
- `base_rate`: validation 0.5545, held-out 0.4528 on `pr_auc`

[benchmark_proteingym_clinical.label] # Model card: benchmark_proteingym_clinical.label

[benchmark_proteingym_clinical.label] _model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

[benchmark_proteingym_clinical.label] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[benchmark_proteingym_clinical.label] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_label_integer`
- baseline fallback: `base_rate`

[benchmark_proteingym_clinical.label] ## Intended use
- separates clinically pathogenic from benign missense variants
- target `target_label_integer`, dataset `benchmark_proteingym_clinical`

[benchmark_proteingym_clinical.label] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[benchmark_proteingym_clinical.label] ## Primary metric
- pr_auc: gbt_lightgbm held-out 0.7472; gbt_lightgbm validation 0.7406; base_rate held-out 0.5181
- skill_primary: gbt_lightgbm held-out 0.2291
- skill_primary_ci_high: gbt_lightgbm held-out 0.2679
- skill_primary_ci_low: gbt_lightgbm held-out 0.1914

[benchmark_proteingym_clinical.label] ## Flags
- none

[benchmark_proteingym_clinical.label] ## Conditions and known limits
- none

[benchmark_proteingym_clinical.label] ## Disclosures
- none

[benchmark_proteingym_clinical.label] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[benchmark_proteingym_clinical.label] ## Baseline fallback
- `base_rate`: validation 0.4891, held-out 0.5181 on `pr_auc`

[clingen_validity.validity] # Model card: clingen_validity.validity

[clingen_validity.validity] _model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

[clingen_validity.validity] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[clingen_validity.validity] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_is_definitive_or_strong`
- baseline fallback: `base_rate`

[clingen_validity.validity] ## Intended use
- estimates the probability that a gene and disease pair has definitive or strong validity
- target `target_is_definitive_or_strong`, dataset `clingen_validity`

[clingen_validity.validity] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[clingen_validity.validity] ## Primary metric
- pr_auc: gbt_lightgbm held-out 0.7719; gbt_lightgbm validation 0.7505; base_rate held-out 0.6288
- skill_primary: gbt_lightgbm held-out 0.1431
- skill_primary_ci_high: gbt_lightgbm held-out 0.1856
- skill_primary_ci_low: gbt_lightgbm held-out 0.1036

[clingen_validity.validity] ## Flags
- none

[clingen_validity.validity] ## Conditions and known limits
- none

[clingen_validity.validity] ## Disclosures
- none

[clingen_validity.validity] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[clingen_validity.validity] ## Baseline fallback
- `base_rate`: validation 0.6623, held-out 0.6288 on `pr_auc`

[depmap_essentiality.essential] # Model card: depmap_essentiality.essential

[depmap_essentiality.essential] _model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

[depmap_essentiality.essential] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[depmap_essentiality.essential] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_is_essential`
- baseline fallback: `base_rate`

[depmap_essentiality.essential] ## Intended use
- estimates the probability that a gene is essential in a cell line
- target `target_is_essential`, dataset `depmap_essentiality`

[depmap_essentiality.essential] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[depmap_essentiality.essential] ## Primary metric
- pr_auc: gbt_lightgbm held-out 0.6319; gbt_lightgbm validation 0.6692; base_rate held-out 0.09781
- skill_primary: gbt_lightgbm held-out 0.5341
- skill_primary_ci_high: gbt_lightgbm held-out 0.5842
- skill_primary_ci_low: gbt_lightgbm held-out 0.4821

[depmap_essentiality.essential] ## Flags
- none

[depmap_essentiality.essential] ## Conditions and known limits
- none

[depmap_essentiality.essential] ## Disclosures
- none

[depmap_essentiality.essential] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[depmap_essentiality.essential] ## Baseline fallback
- `base_rate`: validation 0.09901, held-out 0.09781 on `pr_auc`

[dms_effect.damaging] # Model card: dms_effect.damaging

[dms_effect.damaging] _model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

[dms_effect.damaging] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[dms_effect.damaging] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_is_damaging`
- baseline fallback: `base_rate`

[dms_effect.damaging] ## Intended use
- estimates the probability that a mutant is damaging in a deep mutational scan
- target `target_is_damaging`, dataset `dms_effect`

[dms_effect.damaging] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[dms_effect.damaging] ## Primary metric
- pr_auc: gbt_lightgbm held-out 0.6912; gbt_lightgbm validation 0.6619; base_rate held-out 0.5925
- skill_primary: gbt_lightgbm held-out 0.09861
- skill_primary_ci_high: gbt_lightgbm held-out 0.1524
- skill_primary_ci_low: gbt_lightgbm held-out 0.05043

[dms_effect.damaging] ## Flags
- none

[dms_effect.damaging] ## Conditions and known limits
- none

[dms_effect.damaging] ## Disclosures
- none

[dms_effect.damaging] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[dms_effect.damaging] ## Baseline fallback
- `base_rate`: validation 0.4761, held-out 0.5925 on `pr_auc`

[gene_cancer_role.cancer_role] # Model card: gene_cancer_role.cancer_role

[gene_cancer_role.cancer_role] _model `gbt_lightgbm`, primary metric `balanced_accuracy` (higher is better)_

[gene_cancer_role.cancer_role] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[gene_cancer_role.cancer_role] ## Purpose and task
- paradigm: supervised; task type: multiclass
- target: `target_gene_cancer_role`
- baseline fallback: `majority_class`

[gene_cancer_role.cancer_role] ## Intended use
- predicts the cancer role class of a gene
- target `target_gene_cancer_role`, dataset `gene_cancer_role`

[gene_cancer_role.cancer_role] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[gene_cancer_role.cancer_role] ## Primary metric
- balanced_accuracy: gbt_lightgbm held-out 0.8598; gbt_lightgbm validation 0.8474; majority_class held-out 0.3333
- skill_primary: gbt_lightgbm held-out 0.5265
- skill_primary_ci_high: gbt_lightgbm held-out 0.578
- skill_primary_ci_low: gbt_lightgbm held-out 0.4796

[gene_cancer_role.cancer_role] ## Flags
- none

[gene_cancer_role.cancer_role] ## Conditions and known limits
- none

[gene_cancer_role.cancer_role] ## Disclosures
- none

[gene_cancer_role.cancer_role] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[gene_cancer_role.cancer_role] ## Baseline fallback
- `majority_class`: validation 0.3333, held-out 0.3333 on `balanced_accuracy`

[gene_disease_progression.strengthened] # Model card: gene_disease_progression.strengthened

[gene_disease_progression.strengthened] _model `logistic`, primary metric `pr_auc` (higher is better)_

[gene_disease_progression.strengthened] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[gene_disease_progression.strengthened] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_is_strengthened`
- baseline fallback: `base_rate`

[gene_disease_progression.strengthened] ## Intended use
- estimates the probability that a gene and disease pair gains evidence from 2021 to 2025
- target `target_is_strengthened`, dataset `gene_disease_progression`

[gene_disease_progression.strengthened] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[gene_disease_progression.strengthened] ## Primary metric
- pr_auc: logistic held-out 0.4335; logistic validation 0.4007; base_rate held-out 0.003532
- skill_primary: logistic held-out 0.43
- skill_primary_ci_high: logistic held-out 0.5119
- skill_primary_ci_low: logistic held-out 0.3929

[gene_disease_progression.strengthened] ## Flags
- none

[gene_disease_progression.strengthened] ## Conditions and known limits
- none

[gene_disease_progression.strengthened] ## Disclosures
- none

[gene_disease_progression.strengthened] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[gene_disease_progression.strengthened] ## Baseline fallback
- `base_rate`: validation 0.004302, held-out 0.003532 on `pr_auc`

[gene_pharmacogene.pharmacogene] # Model card: gene_pharmacogene.pharmacogene

[gene_pharmacogene.pharmacogene] _model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

[gene_pharmacogene.pharmacogene] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[gene_pharmacogene.pharmacogene] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_is_pharmacogene`
- baseline fallback: `base_rate`

[gene_pharmacogene.pharmacogene] ## Intended use
- estimates the probability that a gene is a pharmacogene
- target `target_is_pharmacogene`, dataset `gene_pharmacogene`

[gene_pharmacogene.pharmacogene] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[gene_pharmacogene.pharmacogene] ## Primary metric
- pr_auc: gbt_lightgbm held-out 0.9939; gbt_lightgbm validation 0.9937; base_rate held-out 0.1096
- skill_primary: gbt_lightgbm held-out 0.8843
- skill_primary_ci_high: gbt_lightgbm held-out 0.8876
- skill_primary_ci_low: gbt_lightgbm held-out 0.8811

[gene_pharmacogene.pharmacogene] ## Flags
- none

[gene_pharmacogene.pharmacogene] ## Conditions and known limits
- none

[gene_pharmacogene.pharmacogene] ## Disclosures
- none

[gene_pharmacogene.pharmacogene] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[gene_pharmacogene.pharmacogene] ## Baseline fallback
- `base_rate`: validation 0.1086, held-out 0.1096 on `pr_auc`

[gtex_expression.expression] # Model card: gtex_expression.expression

[gtex_expression.expression] _model `gbt_lightgbm`, primary metric `mae` (lower is better)_

[gtex_expression.expression] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[gtex_expression.expression] ## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_log_tpm`
- baseline fallback: `train_mean`

[gtex_expression.expression] ## Intended use
- estimates the log expression level of a gene in a tissue
- target `target_log_tpm`, dataset `gtex_expression`

[gtex_expression.expression] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[gtex_expression.expression] ## Primary metric
- mae: gbt_lightgbm held-out 0.2189; gbt_lightgbm validation 0.2161; train_mean held-out 0.9467
- skill_primary: gbt_lightgbm held-out 0.7688
- skill_primary_ci_high: gbt_lightgbm held-out 0.7794
- skill_primary_ci_low: gbt_lightgbm held-out 0.7641

[gtex_expression.expression] ## Flags
- none

[gtex_expression.expression] ## Conditions and known limits
- none

[gtex_expression.expression] ## Disclosures
- none

[gtex_expression.expression] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[gtex_expression.expression] ## Baseline fallback
- `train_mean`: validation 0.9582, held-out 0.9467 on `mae`

[haploinsufficiency.haploinsufficient] # Model card: haploinsufficiency.haploinsufficient

[haploinsufficiency.haploinsufficient] _model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

[haploinsufficiency.haploinsufficient] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[haploinsufficiency.haploinsufficient] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_is_haploinsufficient`
- baseline fallback: `base_rate`

[haploinsufficiency.haploinsufficient] ## Intended use
- estimates the probability that a gene is intolerant of loss of function
- target `target_is_haploinsufficient`, dataset `haploinsufficiency`

[haploinsufficiency.haploinsufficient] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[haploinsufficiency.haploinsufficient] ## Primary metric
- pr_auc: gbt_lightgbm held-out 0.73; gbt_lightgbm validation 0.7194; base_rate held-out 0.1782
- skill_primary: gbt_lightgbm held-out 0.5518
- skill_primary_ci_high: gbt_lightgbm held-out 0.5852
- skill_primary_ci_low: gbt_lightgbm held-out 0.5178

[haploinsufficiency.haploinsufficient] ## Flags
- none

[haploinsufficiency.haploinsufficient] ## Conditions and known limits
- none

[haploinsufficiency.haploinsufficient] ## Disclosures
- none

[haploinsufficiency.haploinsufficient] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[haploinsufficiency.haploinsufficient] ## Baseline fallback
- `base_rate`: validation 0.1805, held-out 0.1782 on `pr_auc`

[trial_termination.terminated] # Model card: trial_termination.terminated

[trial_termination.terminated] _model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

[trial_termination.terminated] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[trial_termination.terminated] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_is_terminated`
- baseline fallback: `base_rate`

[trial_termination.terminated] ## Intended use
- estimates the probability that a clinical trial ends terminated
- target `target_is_terminated`, dataset `trial_termination`

[trial_termination.terminated] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[trial_termination.terminated] ## Primary metric
- pr_auc: gbt_lightgbm held-out 0.4546; gbt_lightgbm validation 0.4148; base_rate held-out 0.09651
- skill_primary: gbt_lightgbm held-out 0.3581
- skill_primary_ci_high: gbt_lightgbm held-out 0.3734
- skill_primary_ci_low: gbt_lightgbm held-out 0.3415

[trial_termination.terminated] ## Flags
- none

[trial_termination.terminated] ## Conditions and known limits
- none

[trial_termination.terminated] ## Disclosures
- none

[trial_termination.terminated] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[trial_termination.terminated] ## Baseline fallback
- `base_rate`: validation 0.1065, held-out 0.09651 on `pr_auc`

[variant_actionable_rare.actionable] # Model card: variant_actionable_rare.actionable

[variant_actionable_rare.actionable] _model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

[variant_actionable_rare.actionable] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[variant_actionable_rare.actionable] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_is_clinically_actionable_rare_variant`
- baseline fallback: `base_rate`

[variant_actionable_rare.actionable] ## Intended use
- estimates the probability that a rare variant is clinically actionable
- target `target_is_clinically_actionable_rare_variant`, dataset `variant_actionable_rare`

[variant_actionable_rare.actionable] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[variant_actionable_rare.actionable] ## Primary metric
- pr_auc: gbt_lightgbm held-out 0.9505; gbt_lightgbm validation 0.9456; base_rate held-out 0.01487
- skill_primary: gbt_lightgbm held-out 0.9357
- skill_primary_ci_high: gbt_lightgbm held-out 0.9549
- skill_primary_ci_low: gbt_lightgbm held-out 0.9369

[variant_actionable_rare.actionable] ## Flags
- none

[variant_actionable_rare.actionable] ## Conditions and known limits
- none

[variant_actionable_rare.actionable] ## Disclosures
- none

[variant_actionable_rare.actionable] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[variant_actionable_rare.actionable] ## Baseline fallback
- `base_rate`: validation 0.01378, held-out 0.01487 on `pr_auc`

[variant_carrier_screening.carrier] # Model card: variant_carrier_screening.carrier

[variant_carrier_screening.carrier] _model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

[variant_carrier_screening.carrier] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[variant_carrier_screening.carrier] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_is_carrier_screening_candidate`
- baseline fallback: `base_rate`

[variant_carrier_screening.carrier] ## Intended use
- estimates the probability that a variant is a carrier-screening candidate
- target `target_is_carrier_screening_candidate`, dataset `variant_carrier_screening`

[variant_carrier_screening.carrier] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[variant_carrier_screening.carrier] ## Primary metric
- pr_auc: gbt_lightgbm held-out 0.647; gbt_lightgbm validation 0.6498; base_rate held-out 0.08873
- skill_primary: gbt_lightgbm held-out 0.5582
- skill_primary_ci_high: gbt_lightgbm held-out 0.5674
- skill_primary_ci_low: gbt_lightgbm held-out 0.5364

[variant_carrier_screening.carrier] ## Flags
- none

[variant_carrier_screening.carrier] ## Conditions and known limits
- none

[variant_carrier_screening.carrier] ## Disclosures
- none

[variant_carrier_screening.carrier] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[variant_carrier_screening.carrier] ## Baseline fallback
- `base_rate`: validation 0.09026, held-out 0.08873 on `pr_auc`

[variant_high_impact.high_impact] # Model card: variant_high_impact.high_impact

[variant_high_impact.high_impact] _model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

[variant_high_impact.high_impact] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[variant_high_impact.high_impact] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_is_high_impact`
- baseline fallback: `base_rate`

[variant_high_impact.high_impact] ## Intended use
- estimates the probability that a variant has a high predicted impact
- target `target_is_high_impact`, dataset `variant_high_impact`

[variant_high_impact.high_impact] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[variant_high_impact.high_impact] ## Primary metric
- pr_auc: gbt_lightgbm held-out 0.9876; gbt_lightgbm validation 0.9874; base_rate held-out 0.3627
- skill_primary: gbt_lightgbm held-out 0.6249
- skill_primary_ci_high: gbt_lightgbm held-out 0.7427
- skill_primary_ci_low: gbt_lightgbm held-out 0.5887

[variant_high_impact.high_impact] ## Flags
- none

[variant_high_impact.high_impact] ## Conditions and known limits
- none

[variant_high_impact.high_impact] ## Disclosures
- none

[variant_high_impact.high_impact] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[variant_high_impact.high_impact] ## Baseline fallback
- `base_rate`: validation 0.3754, held-out 0.3627 on `pr_auc`
