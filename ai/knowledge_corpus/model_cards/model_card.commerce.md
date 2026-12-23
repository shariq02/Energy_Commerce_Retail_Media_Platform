---
unit_id: model_card.commerce
kind: model_card
ecosystem: commerce
source:
- path: src/model_cards/commerce/cart_abandonment.purchase.md
  sha256: c5483a913e95a14647daea7b152e3d25c89e2a252e93b7c62ccc99251809cc34
- path: src/model_cards/commerce/lapse_ga4.return.md
  sha256: 67781aa3a2ebacb972874a3886f657d54ea9cff06a560ef167f8d65008e0c7d7
- path: src/model_cards/commerce/lapse_rees46.return.md
  sha256: 9b4e7837ea13ea7f03b95d343000d48157a3c8d6bc6b45362f806c7b7e1cc233
- path: src/model_cards/commerce/next_item_ga4.next_item.md
  sha256: 90b7c640f762a7c0cfe47dfd7f1cea7233db76a7e80b456bed334a7b3443d1b6
- path: src/model_cards/commerce/next_item_rees46.next_item.md
  sha256: 5b3a93b2153012b7b6b5fc389bd161de0b1b0b6c09e5dbb55bdd70f4563db195
- path: src/model_cards/commerce/retail_demand_monthly.volume_change.md
  sha256: 3eef7999b05ff1a018d567e1b88d99b4b0afa321d632a6d9c27b0996f26c191e
- path: src/model_cards/commerce/rl_session_sequences.policy.md
  sha256: 20849692df8c6b42b4ea630529ecc74f15d9ba818cda7a6925a7a0d4a5443430
- path: src/model_cards/commerce/session_purchase_ga4.purchase.md
  sha256: da6493930caf4af7ffbde0f6638f769656a8ae897021f1eb6540f73b1321cfc8
- path: src/model_cards/commerce/session_purchase_rees46.purchase.md
  sha256: f499be0f3a9418f2ee5b40f633248f09cb4f0732b84e84f576744fcd5311175a
- path: src/model_cards/commerce/session_revenue.revenue.md
  sha256: 4a07cbe085c5ecd1b45bbf1de65453335f38ff1ab870aff324fdf9e74b795ae5
version: 1
last_updated: '2026-12-09'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-09'
  approved_version: 1
  approved_content_hash: 0f478c7d1fabee0a7b02d300960602dec09445444ef1667c14037a2a4cb72ac5
---

[cart_abandonment.purchase] # Model card: cart_abandonment.purchase

[cart_abandonment.purchase] _model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

[cart_abandonment.purchase] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[cart_abandonment.purchase] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_purchase_after_cart`
- baseline fallback: `base_rate`

[cart_abandonment.purchase] ## Intended use
- estimates the probability that a REES46 session buys after the first cart event
- target `target_purchase_after_cart`, dataset `cart_abandonment`

[cart_abandonment.purchase] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[cart_abandonment.purchase] ## Primary metric
- pr_auc: gbt_lightgbm held-out 0.5958; gbt_lightgbm validation 0.596; base_rate held-out 0.3712
- skill_primary: gbt_lightgbm held-out 0.2246
- skill_primary_ci_high: gbt_lightgbm held-out 0.2339
- skill_primary_ci_low: gbt_lightgbm held-out 0.2211

[cart_abandonment.purchase] ## Flags
- none

[cart_abandonment.purchase] ## Conditions and known limits
- none

[cart_abandonment.purchase] ## Disclosures
- none

[cart_abandonment.purchase] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[cart_abandonment.purchase] ## Baseline fallback
- `base_rate`: validation 0.3723, held-out 0.3712 on `pr_auc`

[lapse_ga4.return] # Model card: lapse_ga4.return

[lapse_ga4.return] _model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

[lapse_ga4.return] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[lapse_ga4.return] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_returned`
- baseline fallback: `base_rate`

[lapse_ga4.return] ## Intended use
- estimates the probability that a GA4 user returns
- target `target_returned`, dataset `lapse_ga4`

[lapse_ga4.return] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[lapse_ga4.return] ## Primary metric
- pr_auc: gbt_lightgbm held-out 0.1872; gbt_lightgbm validation 0.2094; base_rate held-out 0.07814
- skill_primary: gbt_lightgbm held-out 0.109
- skill_primary_ci_high: gbt_lightgbm held-out 0.1375
- skill_primary_ci_low: gbt_lightgbm held-out 0.08881

[lapse_ga4.return] ## Flags
- none

[lapse_ga4.return] ## Conditions and known limits
- none

[lapse_ga4.return] ## Disclosures
- none

[lapse_ga4.return] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[lapse_ga4.return] ## Baseline fallback
- `base_rate`: validation 0.07863, held-out 0.07814 on `pr_auc`

[lapse_rees46.return] # Model card: lapse_rees46.return

[lapse_rees46.return] _model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

[lapse_rees46.return] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[lapse_rees46.return] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_returned`
- baseline fallback: `base_rate`

[lapse_rees46.return] ## Intended use
- estimates the probability that a REES46 user returns
- target `target_returned`, dataset `lapse_rees46`

[lapse_rees46.return] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[lapse_rees46.return] ## Primary metric
- pr_auc: gbt_lightgbm held-out 0.7321; gbt_lightgbm validation 0.7318; base_rate held-out 0.463
- skill_primary: gbt_lightgbm held-out 0.2692
- skill_primary_ci_high: gbt_lightgbm held-out 0.2718
- skill_primary_ci_low: gbt_lightgbm held-out 0.2647

[lapse_rees46.return] ## Flags
- none

[lapse_rees46.return] ## Conditions and known limits
- none

[lapse_rees46.return] ## Disclosures
- none

[lapse_rees46.return] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[lapse_rees46.return] ## Baseline fallback
- `base_rate`: validation 0.4634, held-out 0.463 on `pr_auc`

[next_item_ga4.next_item] # Model card: next_item_ga4.next_item

[next_item_ga4.next_item] _model `sequence_transformer`, primary metric `ndcg_at_10` (higher is better)_

[next_item_ga4.next_item] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[next_item_ga4.next_item] ## Purpose and task
- paradigm: ranking; task type: ranking
- target: `target_next_product_id`
- baseline fallback: `popularity`

[next_item_ga4.next_item] ## Intended use
- ranks products by the probability of being the next product in a GA4 session
- target `target_next_product_id`, dataset `next_item_ga4`

[next_item_ga4.next_item] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[next_item_ga4.next_item] ## Primary metric
- ndcg_at_10: sequence_transformer held-out 0.4674; sequence_transformer validation 0.4689; popularity held-out 0.0749
- skill_primary: sequence_transformer held-out 0.3925
- skill_primary_ci_high: sequence_transformer held-out 0.4032
- skill_primary_ci_low: sequence_transformer held-out 0.3899

[next_item_ga4.next_item] ## Flags
- none

[next_item_ga4.next_item] ## Conditions and known limits
- none

[next_item_ga4.next_item] ## Disclosures
- The only baseline is item popularity; there is no baseline that uses the items already seen in the session.

[next_item_ga4.next_item] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[next_item_ga4.next_item] ## Baseline fallback
- `popularity`: validation 0.07576, held-out 0.0749 on `ndcg_at_10`

[next_item_rees46.next_item] # Model card: next_item_rees46.next_item

[next_item_rees46.next_item] _model `sequence_transformer`, primary metric `ndcg_at_10` (higher is better)_

[next_item_rees46.next_item] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[next_item_rees46.next_item] ## Purpose and task
- paradigm: ranking; task type: ranking
- target: `target_next_product_id`
- baseline fallback: `popularity`

[next_item_rees46.next_item] ## Intended use
- ranks products by the probability of being the next product in a REES46 session
- target `target_next_product_id`, dataset `next_item_rees46`

[next_item_rees46.next_item] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[next_item_rees46.next_item] ## Primary metric
- ndcg_at_10: sequence_transformer held-out 0.09919; sequence_transformer validation 0.0963; popularity held-out 0.01693
- skill_primary: sequence_transformer held-out 0.08227
- skill_primary_ci_high: sequence_transformer held-out 0.08695
- skill_primary_ci_low: sequence_transformer held-out 0.07947

[next_item_rees46.next_item] ## Flags
- none

[next_item_rees46.next_item] ## Conditions and known limits
- none

[next_item_rees46.next_item] ## Disclosures
- none

[next_item_rees46.next_item] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[next_item_rees46.next_item] ## Baseline fallback
- `popularity`: validation 0.01624, held-out 0.01693 on `ndcg_at_10`

[retail_demand_monthly.volume_change] # Model card: retail_demand_monthly.volume_change

[retail_demand_monthly.volume_change] _model `ridge`, primary metric `mae` (lower is better)_

[retail_demand_monthly.volume_change] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[retail_demand_monthly.volume_change] ## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_retail_volume_change`
- baseline fallback: `persistence`

[retail_demand_monthly.volume_change] ## Intended use
- estimates the monthly change of the German retail volume
- target `target_retail_volume_change`, dataset `retail_demand_monthly`

[retail_demand_monthly.volume_change] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[retail_demand_monthly.volume_change] ## Primary metric
- mae: ridge held-out 5.268; ridge validation 5.044; persistence held-out 8.221
- skill_primary: ridge held-out 0.3592
- skill_primary_ci_high: ridge held-out 0.498
- skill_primary_ci_low: ridge held-out 0.1608

[retail_demand_monthly.volume_change] ## Flags
- none

[retail_demand_monthly.volume_change] ## Conditions and known limits
- none

[retail_demand_monthly.volume_change] ## Disclosures
- none

[retail_demand_monthly.volume_change] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[retail_demand_monthly.volume_change] ## Baseline fallback
- `persistence`: validation 8.709, held-out 8.221 on `mae`

[rl_session_sequences.policy] # Model card: rl_session_sequences.policy

[rl_session_sequences.policy] _model `sequence_gru`, primary metric `action_agreement` (higher is better)_

[rl_session_sequences.policy] ## Decision
- decision: `approved_with_conditions`
- restriction: `offline_only`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02, R09

[rl_session_sequences.policy] ## Purpose and task
- paradigm: offline_rl; task type: policy
- target: `target_action_event_type`
- baseline fallback: `most_frequent_event`

[rl_session_sequences.policy] ## Intended use
- proposes the next event type of a session; evaluated on logged data only
- target `target_action_event_type`, dataset `rl_session_sequences`
- restricted to offline only (see the conditions below)

[rl_session_sequences.policy] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[rl_session_sequences.policy] ## Primary metric
- action_agreement: sequence_gru held-out 0.9439; sequence_gru validation 0.9446; most_frequent_event held-out 0.9433
- skill_primary: sequence_gru held-out 0.0006604
- skill_primary_ci_high: sequence_gru held-out 0.003618
- skill_primary_ci_low: sequence_gru held-out -0.0004193

[rl_session_sequences.policy] ## Flags
- skill interval includes zero: interval -0.0004193 to 0.003618

[rl_session_sequences.policy] ## Conditions and known limits
- skill interval -0.0004193 to 0.003618 includes zero
- offline evidence only; operational feasibility is not shown

[rl_session_sequences.policy] ## Disclosures
- none

[rl_session_sequences.policy] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[rl_session_sequences.policy] ## Baseline fallback
- `most_frequent_event`: validation 0.9442, held-out 0.9433 on `action_agreement`

[session_purchase_ga4.purchase] # Model card: session_purchase_ga4.purchase

[session_purchase_ga4.purchase] _model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

[session_purchase_ga4.purchase] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[session_purchase_ga4.purchase] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_purchase_after_prefix`
- baseline fallback: `base_rate`

[session_purchase_ga4.purchase] ## Intended use
- estimates the probability that a GA4 session ends in a purchase, from the first events of the session
- target `target_purchase_after_prefix`, dataset `session_purchase_ga4`

[session_purchase_ga4.purchase] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[session_purchase_ga4.purchase] ## Primary metric
- pr_auc: gbt_lightgbm held-out 0.4494; gbt_lightgbm validation 0.3886; base_rate held-out 0.2551
- skill_primary: gbt_lightgbm held-out 0.1943
- skill_primary_ci_high: gbt_lightgbm held-out 0.2227
- skill_primary_ci_low: gbt_lightgbm held-out 0.1688

[session_purchase_ga4.purchase] ## Flags
- none

[session_purchase_ga4.purchase] ## Conditions and known limits
- none

[session_purchase_ga4.purchase] ## Disclosures
- none

[session_purchase_ga4.purchase] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[session_purchase_ga4.purchase] ## Baseline fallback
- `base_rate`: validation 0.2376, held-out 0.2551 on `pr_auc`

[session_purchase_rees46.purchase] # Model card: session_purchase_rees46.purchase

[session_purchase_rees46.purchase] _model `gbt_lightgbm`, primary metric `pr_auc` (higher is better)_

[session_purchase_rees46.purchase] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[session_purchase_rees46.purchase] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_purchase_after_prefix`
- baseline fallback: `base_rate`

[session_purchase_rees46.purchase] ## Intended use
- estimates the probability that a REES46 session ends in a purchase, from the first events of the session
- target `target_purchase_after_prefix`, dataset `session_purchase_rees46`

[session_purchase_rees46.purchase] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[session_purchase_rees46.purchase] ## Primary metric
- pr_auc: gbt_lightgbm held-out 0.44; gbt_lightgbm validation 0.4397; base_rate held-out 0.08171
- skill_primary: gbt_lightgbm held-out 0.3583
- skill_primary_ci_high: gbt_lightgbm held-out 0.3491
- skill_primary_ci_low: gbt_lightgbm held-out 0.3189

[session_purchase_rees46.purchase] ## Flags
- none

[session_purchase_rees46.purchase] ## Conditions and known limits
- none

[session_purchase_rees46.purchase] ## Disclosures
- none

[session_purchase_rees46.purchase] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[session_purchase_rees46.purchase] ## Baseline fallback
- `base_rate`: validation 0.08128, held-out 0.08171 on `pr_auc`

[session_revenue.revenue] # Model card: session_revenue.revenue

[session_revenue.revenue] _model `ridge`, primary metric `mae` (lower is better)_

[session_revenue.revenue] ## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02

[session_revenue.revenue] ## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_session_revenue`
- baseline fallback: `train_mean`

[session_revenue.revenue] ## Intended use
- estimates the revenue of a GA4 session that ends in a purchase
- target `target_session_revenue`, dataset `session_revenue`

[session_revenue.revenue] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[session_revenue.revenue] ## Primary metric
- mae: ridge held-out 56.45; ridge validation 56.88; train_mean held-out 56.98
- skill_primary: ridge held-out 0.009261
- skill_primary_ci_high: ridge held-out 0.0333
- skill_primary_ci_low: ridge held-out -0.02119

[session_revenue.revenue] ## Flags
- skill interval includes zero: interval -0.02119 to 0.0333

[session_revenue.revenue] ## Conditions and known limits
- skill interval -0.02119 to 0.0333 includes zero

[session_revenue.revenue] ## Disclosures
- none

[session_revenue.revenue] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[session_revenue.revenue] ## Baseline fallback
- `train_mean`: validation 57.87, held-out 56.98 on `mae`
