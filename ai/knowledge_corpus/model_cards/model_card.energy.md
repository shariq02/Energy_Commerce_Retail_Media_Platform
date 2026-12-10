---
unit_id: model_card.energy
kind: model_card
ecosystem: energy
source:
- path: src/model_cards/energy/bias.bias.md
  sha256: 70383c6f2de56927075a3e00c18bdcdba8fcafb6cf21a2e1ef3c5dd2e922ee2e
- path: src/model_cards/energy/capacity_additions.additions.md
  sha256: 9deb32ae8127b85652135d8166d615556078521f7d68fa81a6c589cd76379fea
- path: src/model_cards/energy/ccpp.output.md
  sha256: 100bdadbfba17ab6a50d4c0057de8186351cd38de7d48c292af62acf64295418
- path: src/model_cards/energy/cross_border_spread.spread.md
  sha256: a6db04dc43002c99b2d6b2ff2b7b387b3a39bed4cc783ed1aa617edb08d48cb0
- path: src/model_cards/energy/honda_anomaly.anomaly.md
  sha256: 569a24e528b56f26c9fcecf5cbce02fbe07113b35f1a5481958f453ee6ada1b7
- path: src/model_cards/energy/honda_forecast.increment.md
  sha256: 47cca7651f6ae3674a3a6f6563806a2a4962f24e02cc56d954ec4bcfc43ff5cc
- path: src/model_cards/energy/load.load.md
  sha256: c16da6b307687b2a703282158d6c17e32624e4c11637671c7989315d27924ea5
- path: src/model_cards/energy/price_daily.price.md
  sha256: d8c6e906bd28d5022a4bf351fb321dd344eecb96df5d22e88ef34be2eca35241
- path: src/model_cards/energy/price_quarter_hour.negative_price.md
  sha256: 74c93633af0706ec2869beb02fc0cec1401efd73a7b3b56c9d9a799e4884cfb4
- path: src/model_cards/energy/price_quarter_hour.price.md
  sha256: b6d83717bef280d9335539dee1b748887797082a6f86c37312d8db1a90bee9ed
- path: src/model_cards/energy/price_spike.spike.md
  sha256: 23d9f1728f7f1d8948f00eb1844ab67e07ca5ccfb2738289467c3c3966e2e9e1
- path: src/model_cards/energy/price_volatility.volatility.md
  sha256: de4f94d2cd98062ff020277968e1e4e835273092e4b6f82bd40ef418f4b0cb72
- path: src/model_cards/energy/redispatch.any_event.md
  sha256: 6b094490db80da0a2dc6f2bb677e5bf00ba7eec8002473214ccbe21ddedb9f5f
- path: src/model_cards/energy/redispatch.event_energy.md
  sha256: aed18512a486a964880e1f879682ada118a5c7f73b37ec1791dae332342fbcad
- path: src/model_cards/energy/rl_pumped_storage.policy.md
  sha256: ee82fc1d3b1d96abe50b28ab625bbaeb4cd46e53dfb4003aa26c2ec2feafe72f
- path: src/model_cards/energy/rl_redispatch.policy.md
  sha256: de89e7a403cd83888e66010919d151b90b6e286002f5b4658c684d940c5c470e
- path: src/model_cards/energy/survival.unit_lifetime.md
  sha256: 710e680b0b8b87647e84c53030aaeb7100ba0559a0119082b5f84bf14708be43
- path: src/model_cards/energy/weather_imputation.reconstruction.md
  sha256: e6c8ec7782827d084a408461643c35b0fe735baf958d328def7cbcc40accc3d6
- path: src/model_cards/energy/zone_generation.generation.md
  sha256: 73f8096cf392f12fbfe14faf2551a19b5ddc86a7a7ed3c40a4f55e68fd70bf3b
version: 1
last_updated: '2026-12-09'
approval:
  status: approved
  approver: nobody
  approved_at: '2026-12-09'
  approved_version: 1
  approved_content_hash: 4f84f95f6768c03a5c75bdf0b35652afc29fd472364337249145948fdcc83d4c
---

[bias.bias] # Model card: bias.bias

[bias.bias] _model `gbt_lightgbm`, primary metric `mae` (lower is better)_

[bias.bias] ## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R07, R11

[bias.bias] ## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_bias_mwh`
- baseline fallback: `zero_correction`

[bias.bias] ## Intended use
- estimates the bias of the published generation forecast in MWh, per forecast scope
- target `target_bias_mwh`, dataset `bias`

[bias.bias] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[bias.bias] ## Primary metric
- mae: gbt_lightgbm held-out 1.657e+04; gbt_lightgbm validation 1.534e+04; zero_correction held-out 1.033e+05
- skill_primary: gbt_lightgbm held-out 0.8396
- skill_primary_ci_high: gbt_lightgbm held-out 0.852
- skill_primary_ci_low: gbt_lightgbm held-out 0.8269

[bias.bias] ## Flags
- none

[bias.bias] ## Conditions and known limits
- segments not approved: offshore_wind
- segments with positive skill but no uncertainty interval, conditional until an interval is recorded: onshore_wind (0.0273), other (0.97), photovoltaic (0.037), wind_and_photovoltaic (0.0256)

[bias.bias] ## Disclosures
- none

[bias.bias] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[bias.bias] ## Baseline fallback
- `zero_correction`: validation 9.365e+04, held-out 1.033e+05 on `mae`

[capacity_additions.additions] # Model card: capacity_additions.additions

[capacity_additions.additions] _model `poisson_gbt_lightgbm`, primary metric `mae` (lower is better)_

[capacity_additions.additions] ## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02

[capacity_additions.additions] ## Purpose and task
- paradigm: supervised; task type: regression_count
- target: `target_capacity_added_mw`
- baseline fallback: `seasonal_mean`

[capacity_additions.additions] ## Intended use
- estimates the capacity in MW added per period
- target `target_capacity_added_mw`, dataset `capacity_additions`

[capacity_additions.additions] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[capacity_additions.additions] ## Primary metric
- mae: poisson_gbt_lightgbm held-out 172.7; poisson_gbt_lightgbm validation 152.2; seasonal_mean held-out 173.8
- skill_primary: poisson_gbt_lightgbm held-out 0.006175
- skill_primary_ci_high: poisson_gbt_lightgbm held-out 0.02099
- skill_primary_ci_low: poisson_gbt_lightgbm held-out -0.01055

[capacity_additions.additions] ## Flags
- skill interval includes zero: interval -0.01055 to 0.02099

[capacity_additions.additions] ## Conditions and known limits
- skill interval -0.01055 to 0.02099 includes zero

[capacity_additions.additions] ## Disclosures
- none

[capacity_additions.additions] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[capacity_additions.additions] ## Baseline fallback
- `seasonal_mean`: validation 152, held-out 173.8 on `mae`

[ccpp.output] # Model card: ccpp.output

[ccpp.output] _model `gbt_lightgbm`, primary metric `mae` (lower is better)_

[ccpp.output] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[ccpp.output] ## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_net_output_mw`
- baseline fallback: `train_mean`

[ccpp.output] ## Intended use
- estimates the net electrical output in MW of a combined cycle power plant from its operating conditions
- target `target_net_output_mw`, dataset `ccpp`

[ccpp.output] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[ccpp.output] ## Primary metric
- mae: gbt_lightgbm held-out 2.273; gbt_lightgbm validation 2.503; train_mean held-out 15.03
- skill_primary: gbt_lightgbm held-out 0.8488
- skill_primary_ci_high: gbt_lightgbm held-out 0.8582
- skill_primary_ci_low: gbt_lightgbm held-out 0.8413

[ccpp.output] ## Flags
- none

[ccpp.output] ## Conditions and known limits
- none

[ccpp.output] ## Disclosures
- none

[ccpp.output] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[ccpp.output] ## Baseline fallback
- `train_mean`: validation 14.79, held-out 15.03 on `mae`

[cross_border_spread.spread] # Model card: cross_border_spread.spread

[cross_border_spread.spread] _model `gbt_lightgbm`, primary metric `mae` (lower is better)_

[cross_border_spread.spread] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[cross_border_spread.spread] ## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_spread_eur_per_mwh`
- baseline fallback: `seasonal_naive`

[cross_border_spread.spread] ## Intended use
- estimates the day-ahead price spread to a neighbouring market in EUR per MWh
- target `target_spread_eur_per_mwh`, dataset `cross_border_spread`

[cross_border_spread.spread] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[cross_border_spread.spread] ## Primary metric
- mae: gbt_lightgbm held-out 13.01; gbt_lightgbm validation 12.68; seasonal_naive held-out 17.27
- skill_primary: gbt_lightgbm held-out 0.2469
- skill_primary_ci_high: gbt_lightgbm held-out 0.2695
- skill_primary_ci_low: gbt_lightgbm held-out 0.2253

[cross_border_spread.spread] ## Flags
- none

[cross_border_spread.spread] ## Conditions and known limits
- none

[cross_border_spread.spread] ## Disclosures
- none

[cross_border_spread.spread] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[cross_border_spread.spread] ## Baseline fallback
- `seasonal_naive`: validation 16.33, held-out 17.27 on `mae`

[honda_anomaly.anomaly] # Model card: honda_anomaly.anomaly

[honda_anomaly.anomaly] _model `forecast_residual_lightgbm`, primary metric `pr_auc` (higher is better)_

[honda_anomaly.anomaly] ## Decision
- decision: `approved_with_conditions`
- restriction: `offline_only`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R09

[honda_anomaly.anomaly] ## Purpose and task
- paradigm: unsupervised; task type: anomaly
- target: `injected_anomaly`
- baseline fallback: `seasonal_zscore`

[honda_anomaly.anomaly] ## Intended use
- scores Honda site energy readings for anomalies; the evidence rests on injected anomalies
- target `injected_anomaly`, dataset `honda_anomaly`
- restricted to offline only (see the conditions below)

[honda_anomaly.anomaly] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[honda_anomaly.anomaly] ## Primary metric
- pr_auc: forecast_residual_lightgbm held-out 0.5568; forecast_residual_lightgbm validation 0.6483; seasonal_zscore held-out 0.357
- skill_primary: forecast_residual_lightgbm held-out 0.1998
- skill_primary_ci_high: forecast_residual_lightgbm held-out 0.3062
- skill_primary_ci_low: forecast_residual_lightgbm held-out 0.08055

[honda_anomaly.anomaly] ## Flags
- none

[honda_anomaly.anomaly] ## Conditions and known limits
- offline evidence only; operational feasibility is not shown

[honda_anomaly.anomaly] ## Disclosures
- none

[honda_anomaly.anomaly] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[honda_anomaly.anomaly] ## Baseline fallback
- `seasonal_zscore`: validation 0.442, held-out 0.357 on `pr_auc`

[honda_forecast.increment] # Model card: honda_forecast.increment

[honda_forecast.increment] _model `gbt_lightgbm`, primary metric `mae` (lower is better)_

[honda_forecast.increment] ## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02, R07, R11

[honda_forecast.increment] ## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_increment`
- baseline fallback: `persistence`

[honda_forecast.increment] ## Intended use
- estimates the next energy increment of a Honda site channel
- target `target_increment`, dataset `honda_forecast`

[honda_forecast.increment] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[honda_forecast.increment] ## Primary metric
- mae: gbt_lightgbm held-out 20.45; gbt_lightgbm validation 17.94; persistence held-out 23.28
- skill_primary: gbt_lightgbm held-out 0.1217
- skill_primary_ci_high: gbt_lightgbm held-out 0.1404
- skill_primary_ci_low: gbt_lightgbm held-out -0.02056

[honda_forecast.increment] ## Flags
- skill interval includes zero: interval -0.02056 to 0.1404

[honda_forecast.increment] ## Conditions and known limits
- skill interval -0.02056 to 0.1404 includes zero
- segments not approved: electricity_combined_heat_and_power
- segments with positive skill but no uncertainty interval, conditional until an interval is recorded: electricity_solar_photovoltaic (0.0424), electricity_total (0.216)

[honda_forecast.increment] ## Disclosures
- none

[honda_forecast.increment] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[honda_forecast.increment] ## Baseline fallback
- `persistence`: validation 20.3, held-out 23.28 on `mae`

[load.load] # Model card: load.load

[load.load] _model `gbt_lightgbm`, primary metric `mae` (lower is better)_

[load.load] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[load.load] ## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_value_mwh`
- baseline fallback: `seasonal_mean`

[load.load] ## Intended use
- estimates the electricity load in MWh
- target `target_value_mwh`, dataset `load`

[load.load] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[load.load] ## Primary metric
- mae: gbt_lightgbm held-out 2.459e+04; gbt_lightgbm validation 2.299e+04; seasonal_mean held-out 6.491e+04
- skill_primary: gbt_lightgbm held-out 0.6212
- skill_primary_ci_high: gbt_lightgbm held-out 0.6603
- skill_primary_ci_low: gbt_lightgbm held-out 0.5786

[load.load] ## Flags
- none

[load.load] ## Conditions and known limits
- none

[load.load] ## Disclosures
- none

[load.load] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[load.load] ## Baseline fallback
- `seasonal_mean`: validation 5.7e+04, held-out 6.491e+04 on `mae`

[price_daily.price] # Model card: price_daily.price

[price_daily.price] _model `quantile_gbt_lightgbm`, primary metric `mae` (lower is better)_

[price_daily.price] ## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R04

[price_daily.price] ## Purpose and task
- paradigm: supervised; task type: regression_price
- target: `target_price_eur_per_mwh`
- baseline fallback: `seasonal_naive`

[price_daily.price] ## Intended use
- estimates the daily electricity price in EUR per MWh
- target `target_price_eur_per_mwh`, dataset `price_daily`

[price_daily.price] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[price_daily.price] ## Primary metric
- mae: quantile_gbt_lightgbm held-out 20.29; quantile_gbt_lightgbm validation 12.45; seasonal_naive held-out 32.74
- skill_primary: quantile_gbt_lightgbm held-out 0.3804
- skill_primary_ci_high: quantile_gbt_lightgbm held-out 0.4744
- skill_primary_ci_low: quantile_gbt_lightgbm held-out 0.2794

[price_daily.price] ## Flags
- validation-to-test degradation above the threshold: primary metric +63.0% worse than on validation

[price_daily.price] ## Conditions and known limits
- primary metric +63.0% worse than on validation; revalidate on newer data before relying on it

[price_daily.price] ## Disclosures
- none

[price_daily.price] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[price_daily.price] ## Baseline fallback
- `seasonal_naive`: validation 28.04, held-out 32.74 on `mae`

[price_quarter_hour.negative_price] # Model card: price_quarter_hour.negative_price

[price_quarter_hour.negative_price] _model `logistic`, primary metric `pr_auc` (higher is better)_

[price_quarter_hour.negative_price] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[price_quarter_hour.negative_price] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_is_negative_price`
- baseline fallback: `base_rate`

[price_quarter_hour.negative_price] ## Intended use
- estimates the probability that a quarter-hour has a negative electricity price
- target `target_is_negative_price`, dataset `price_quarter_hour`

[price_quarter_hour.negative_price] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[price_quarter_hour.negative_price] ## Primary metric
- pr_auc: logistic held-out 0.7244; logistic validation 0.5941; base_rate held-out 0.06131
- skill_primary: logistic held-out 0.6631
- skill_primary_ci_high: logistic held-out 0.7645
- skill_primary_ci_low: logistic held-out 0.4843

[price_quarter_hour.negative_price] ## Flags
- none

[price_quarter_hour.negative_price] ## Conditions and known limits
- none

[price_quarter_hour.negative_price] ## Disclosures
- none

[price_quarter_hour.negative_price] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[price_quarter_hour.negative_price] ## Baseline fallback
- `base_rate`: validation 0.04252, held-out 0.06131 on `pr_auc`

[price_quarter_hour.price] # Model card: price_quarter_hour.price

[price_quarter_hour.price] _model `quantile_gbt_lightgbm`, primary metric `mae` (lower is better)_

[price_quarter_hour.price] ## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02, R04, R08

[price_quarter_hour.price] ## Purpose and task
- paradigm: supervised; task type: regression_price
- target: `target_price_eur_per_mwh`
- baseline fallback: `persistence`

[price_quarter_hour.price] ## Intended use
- estimates the quarter-hour electricity price in EUR per MWh
- target `target_price_eur_per_mwh`, dataset `price_quarter_hour`

[price_quarter_hour.price] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[price_quarter_hour.price] ## Primary metric
- mae: quantile_gbt_lightgbm held-out 39.14; quantile_gbt_lightgbm validation 18.59; persistence held-out 42.93
- skill_primary: quantile_gbt_lightgbm held-out 0.08842
- skill_primary_ci_high: quantile_gbt_lightgbm held-out 0.2287
- skill_primary_ci_low: quantile_gbt_lightgbm held-out -0.1328

[price_quarter_hour.price] ## Flags
- validation-to-test degradation above the threshold: primary metric +110.6% worse than on validation
- skill interval includes zero: interval -0.1328 to 0.2287

[price_quarter_hour.price] ## Conditions and known limits
- skill interval -0.1328 to 0.2287 includes zero
- primary metric +110.6% worse than on validation; revalidate on newer data before relying on it
- 80% interval covers 41.3%, target 80% plus or minus 10%

[price_quarter_hour.price] ## Disclosures
- none

[price_quarter_hour.price] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[price_quarter_hour.price] ## Baseline fallback
- `persistence`: validation 33.15, held-out 42.93 on `mae`

[price_spike.spike] # Model card: price_spike.spike

[price_spike.spike] _model `logistic`, primary metric `pr_auc` (higher is better)_

[price_spike.spike] ## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R04

[price_spike.spike] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_is_price_spike`
- baseline fallback: `base_rate`

[price_spike.spike] ## Intended use
- estimates the probability that the day-ahead price is above 1.5 times the median of the previous 90 days
- target `target_is_price_spike`, dataset `price_spike`

[price_spike.spike] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[price_spike.spike] ## Primary metric
- pr_auc: logistic held-out 0.4305; logistic validation 0.5708; base_rate held-out 0.08664
- skill_primary: logistic held-out 0.3439
- skill_primary_ci_high: logistic held-out 0.4874
- skill_primary_ci_low: logistic held-out 0.2243

[price_spike.spike] ## Flags
- validation-to-test degradation above the threshold: primary metric +24.6% worse than on validation

[price_spike.spike] ## Conditions and known limits
- primary metric +24.6% worse than on validation; revalidate on newer data before relying on it

[price_spike.spike] ## Disclosures
- none

[price_spike.spike] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[price_spike.spike] ## Baseline fallback
- `base_rate`: validation 0.06319, held-out 0.08664 on `pr_auc`

[price_volatility.volatility] # Model card: price_volatility.volatility

[price_volatility.volatility] _model `gbt_lightgbm`, primary metric `mae` (lower is better)_

[price_volatility.volatility] ## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R02

[price_volatility.volatility] ## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_price_volatility_next_7d`
- baseline fallback: `persistence`

[price_volatility.volatility] ## Intended use
- estimates the price volatility of the next seven days
- target `target_price_volatility_next_7d`, dataset `price_volatility`

[price_volatility.volatility] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[price_volatility.volatility] ## Primary metric
- mae: gbt_lightgbm held-out 12.82; gbt_lightgbm validation 11.63; persistence held-out 12.15
- skill_primary: gbt_lightgbm held-out -0.05516
- skill_primary_ci_high: gbt_lightgbm held-out 0.08164
- skill_primary_ci_low: gbt_lightgbm held-out -0.2736

[price_volatility.volatility] ## Flags
- skill interval includes zero: interval -0.2736 to 0.08164
- no skill over the baseline: skill -0.05516

[price_volatility.volatility] ## Conditions and known limits
- skill interval -0.2736 to 0.08164 includes zero

[price_volatility.volatility] ## Disclosures
- none

[price_volatility.volatility] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[price_volatility.volatility] ## Baseline fallback
- `persistence`: validation 12.76, held-out 12.15 on `mae`

[redispatch.any_event] # Model card: redispatch.any_event

[redispatch.any_event] _model `logistic`, primary metric `pr_auc` (higher is better)_

[redispatch.any_event] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[redispatch.any_event] ## Purpose and task
- paradigm: supervised; task type: classification
- target: `target_any_event`
- baseline fallback: `base_rate`

[redispatch.any_event] ## Intended use
- estimates the probability that a redispatch event occurs
- target `target_any_event`, dataset `redispatch`

[redispatch.any_event] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[redispatch.any_event] ## Primary metric
- pr_auc: logistic held-out 0.8976; logistic validation 0.8828; base_rate held-out 0.7008
- skill_primary: logistic held-out 0.1968
- skill_primary_ci_high: logistic held-out 0.2368
- skill_primary_ci_low: logistic held-out 0.1514

[redispatch.any_event] ## Flags
- none

[redispatch.any_event] ## Conditions and known limits
- none

[redispatch.any_event] ## Disclosures
- none

[redispatch.any_event] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[redispatch.any_event] ## Baseline fallback
- `base_rate`: validation 0.6749, held-out 0.7008 on `pr_auc`

[redispatch.event_energy] # Model card: redispatch.event_energy

[redispatch.event_energy] _model `gbt_lightgbm`, primary metric `mae` (lower is better)_

[redispatch.event_energy] ## Decision
- decision: `approved`
- restriction: `none`
- recommended by the rules: `approved`
- overridden by the owner: no
- decided by: owner
- rules applied: none

[redispatch.event_energy] ## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_log_event_energy_mwh`
- baseline fallback: `zone_mean`

[redispatch.event_energy] ## Intended use
- estimates the logarithm of the energy of a redispatch event in MWh
- target `target_log_event_energy_mwh`, dataset `redispatch`

[redispatch.event_energy] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[redispatch.event_energy] ## Primary metric
- mae: gbt_lightgbm held-out 1.082; gbt_lightgbm validation 1.036; zone_mean held-out 1.334
- skill_primary: gbt_lightgbm held-out 0.1889
- skill_primary_ci_high: gbt_lightgbm held-out 0.2343
- skill_primary_ci_low: gbt_lightgbm held-out 0.1426

[redispatch.event_energy] ## Flags
- none

[redispatch.event_energy] ## Conditions and known limits
- none

[redispatch.event_energy] ## Disclosures
- none

[redispatch.event_energy] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[redispatch.event_energy] ## Baseline fallback
- `zone_mean`: validation 1.182, held-out 1.334 on `mae`

[rl_pumped_storage.policy] # Model card: rl_pumped_storage.policy

[rl_pumped_storage.policy] _model `conservative_q`, primary metric `reward_timing` (higher is better)_

[rl_pumped_storage.policy] ## Decision
- decision: `approved_with_conditions`
- restriction: `offline_only`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R09

[rl_pumped_storage.policy] ## Purpose and task
- paradigm: offline_rl; task type: policy
- target: `action_net_mwh`
- baseline fallback: `rule_policy`

[rl_pumped_storage.policy] ## Intended use
- proposes the net pumped-storage action in MWh; evaluated on logged data only
- target `action_net_mwh`, dataset `rl_pumped_storage`
- restricted to offline only (see the conditions below)

[rl_pumped_storage.policy] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[rl_pumped_storage.policy] ## Primary metric
- reward_timing: conservative_q held-out 5.264e+04; conservative_q validation 3.049e+04; rule_policy held-out 4.906e+04
- skill_primary: conservative_q held-out 3577
- skill_primary_ci_high: conservative_q held-out 4859
- skill_primary_ci_low: conservative_q held-out 2387

[rl_pumped_storage.policy] ## Flags
- none

[rl_pumped_storage.policy] ## Conditions and known limits
- offline evidence only; operational feasibility is not shown
- net energy per episode 4.993e+04 for the policy against 1.302e+04 in the logged data

[rl_pumped_storage.policy] ## Disclosures
- none

[rl_pumped_storage.policy] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[rl_pumped_storage.policy] ## Baseline fallback
- `rule_policy`: validation 1.182e+04, held-out 4.906e+04 on `reward_timing`

[rl_redispatch.policy] # Model card: rl_redispatch.policy

[rl_redispatch.policy] _model `reward_weighted_gbt_lightgbm`, primary metric `action_agreement` (higher is better)_

[rl_redispatch.policy] ## Decision
- decision: `approved_with_conditions`
- restriction: `offline_only`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R09

[rl_redispatch.policy] ## Purpose and task
- paradigm: offline_rl; task type: policy
- target: `action_direction`
- baseline fallback: `majority_action`

[rl_redispatch.policy] ## Intended use
- proposes the direction of a redispatch action; evaluated on logged data only
- target `action_direction`, dataset `rl_redispatch`
- restricted to offline only (see the conditions below)

[rl_redispatch.policy] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[rl_redispatch.policy] ## Primary metric
- action_agreement: reward_weighted_gbt_lightgbm held-out 0.6282; reward_weighted_gbt_lightgbm validation 0.6941; majority_action held-out 0.5428
- skill_primary: reward_weighted_gbt_lightgbm held-out 0.08542
- skill_primary_ci_high: reward_weighted_gbt_lightgbm held-out 0.1092
- skill_primary_ci_low: reward_weighted_gbt_lightgbm held-out 0.06467

[rl_redispatch.policy] ## Flags
- none

[rl_redispatch.policy] ## Conditions and known limits
- offline evidence only; operational feasibility is not shown

[rl_redispatch.policy] ## Disclosures
- none

[rl_redispatch.policy] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[rl_redispatch.policy] ## Baseline fallback
- `majority_action`: validation 0.527, held-out 0.5428 on `action_agreement`

[survival.unit_lifetime] # Model card: survival.unit_lifetime

[survival.unit_lifetime] _model `boosted_cox_xgboost`, primary metric `concordance` (higher is better)_

[survival.unit_lifetime] ## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R12

[survival.unit_lifetime] ## Purpose and task
- paradigm: survival; task type: survival
- target: `target_duration_years`
- baseline fallback: `kaplan_meier`

[survival.unit_lifetime] ## Intended use
- estimates the lifetime in years of a generation unit and its probability of still being in operation after 1, 3 and 5 years
- target `target_duration_years`, dataset `survival`

[survival.unit_lifetime] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[survival.unit_lifetime] ## Primary metric
- concordance: boosted_cox_xgboost held-out 0.9669; boosted_cox_xgboost validation 0.9687; kaplan_meier held-out 0.5031
- skill_primary: boosted_cox_xgboost held-out 0.4638
- skill_primary_ci_high: boosted_cox_xgboost held-out 0.4695
- skill_primary_ci_low: boosted_cox_xgboost held-out 0.4576

[survival.unit_lifetime] ## Flags
- none

[survival.unit_lifetime] ## Conditions and known limits
- 5-year calibration gap 0.000904 against 4.05e-05 for the baseline; predicted risk is less well calibrated than the baseline
- the number of events in the held-out partition was not recorded; the concordance and Brier scores rest on an unknown number of events
- revalidate on a new frozen dataset version, with the held-out event count recorded, before relying on the risk values

[survival.unit_lifetime] ## Disclosures
- none

[survival.unit_lifetime] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[survival.unit_lifetime] ## Baseline fallback
- `kaplan_meier`: validation 0.504, held-out 0.5031 on `concordance`

[weather_imputation.reconstruction] # Model card: weather_imputation.reconstruction

[weather_imputation.reconstruction] _model `gbt_cross_variable_lightgbm`, primary metric `skill_mae_mean` (higher is better)_

[weather_imputation.reconstruction] ## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R07, R11

[weather_imputation.reconstruction] ## Purpose and task
- paradigm: self_supervised; task type: reconstruction
- target: `masked_value`
- baseline fallback: `causal_baseline`

[weather_imputation.reconstruction] ## Intended use
- fills missing weather values, per weather variable
- target `masked_value`, dataset `weather_imputation`

[weather_imputation.reconstruction] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[weather_imputation.reconstruction] ## Primary metric
- skill_mae_mean: gbt_cross_variable_lightgbm held-out 0.4362; gbt_cross_variable_lightgbm validation 0.4387; causal_baseline held-out 0
- skill_primary: gbt_cross_variable_lightgbm held-out 0.4362
- skill_primary_ci_high: gbt_cross_variable_lightgbm held-out 0.4533
- skill_primary_ci_low: gbt_cross_variable_lightgbm held-out 0.4171

[weather_imputation.reconstruction] ## Flags
- none

[weather_imputation.reconstruction] ## Conditions and known limits
- segments not approved: wind_direction
- segments with positive skill but no uncertainty interval, conditional until an interval is recorded: air_temperature (0.993), cloud_cover (0.119), dew_point_temperature (0.989), pressure_sea_level (0.299), pressure_station (0.123), relative_humidity (0.543), soil_temperature (0.7), visibility (0.404), wind_speed (0.206)

[weather_imputation.reconstruction] ## Disclosures
- none

[weather_imputation.reconstruction] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[weather_imputation.reconstruction] ## Baseline fallback
- `causal_baseline`: validation 0, held-out 0 on `skill_mae_mean`

[zone_generation.generation] # Model card: zone_generation.generation

[zone_generation.generation] _model `gbt_lightgbm`, primary metric `mae` (lower is better)_

[zone_generation.generation] ## Decision
- decision: `approved_with_conditions`
- restriction: `none`
- recommended by the rules: `approved_with_conditions`
- overridden by the owner: no
- decided by: owner
- rules applied: R04

[zone_generation.generation] ## Purpose and task
- paradigm: supervised; task type: regression
- target: `target_generation_mwh`
- baseline fallback: `capacity_factor`

[zone_generation.generation] ## Intended use
- estimates the generation in MWh of a control zone
- target `target_generation_mwh`, dataset `zone_generation`

[zone_generation.generation] ## Out of scope
- use on entities, periods or ecosystems outside the frozen dataset
- operational use of a model restricted to offline or diagnostic use
- registration, versioning and serving are separate steps

[zone_generation.generation] ## Primary metric
- mae: gbt_lightgbm held-out 1.353e+04; gbt_lightgbm validation 8909; capacity_factor held-out 3.187e+04
- skill_primary: gbt_lightgbm held-out 0.5755
- skill_primary_ci_high: gbt_lightgbm held-out 0.6334
- skill_primary_ci_low: gbt_lightgbm held-out 0.5245

[zone_generation.generation] ## Flags
- validation-to-test degradation above the threshold: primary metric +51.9% worse than on validation

[zone_generation.generation] ## Conditions and known limits
- primary metric +51.9% worse than on validation; revalidate on newer data before relying on it

[zone_generation.generation] ## Disclosures
- none

[zone_generation.generation] ## Revalidation trigger
- a new frozen dataset version, or error on newer data more than 20% above the validation error

[zone_generation.generation] ## Baseline fallback
- `capacity_factor`: validation 2.571e+04, held-out 3.187e+04 on `mae`
