# LOGISTICS NOTEBOOK FINDINGS

_Merged by the findings gate from the files of the model notebooks; a section is replaced when its notebook runs again. Generated: 2027-01-02T14:38Z_

<!-- section: logistics__approve__01_recommend -->
## Approval Recommendation

### model_approval

75 row(s), first 30 shown

| task_id | model_name | role | decision | restriction | overridden | primary_metric | validation_value | evaluated_value |
|---|---|---|---|---|---|---|---|---|
| late_delivery_order.late | logistic | selected | approved_with_conditions |  | False | pr_auc | 0.1555 | 0.0728 |
| late_delivery_order.late | gbt_lightgbm | runner_up | not_approved |  | False | pr_auc | 0.1391 | 0.0979 |
| late_delivery_order.late | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.066 | 0.059 |
| train_arrival_delay.delay | logistic_spark | selected | approved |  | False | pr_auc | 0.2453 | 0.2744 |
| train_arrival_delay.delay | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.1423 | 0.1617 |
| parcel_late_completion.late | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.0542 | 0.0588 |
| parcel_late_completion.late | logistic | runner_up | not_approved |  | False | pr_auc | 0.0291 | 0.0335 |
| parcel_late_completion.late | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.017 | 0.0203 |
| train_arrival_delay.minutes | ridge_spark | selected | not_approved |  | False | mae | 0.6676 | 0.7018 |
| train_arrival_delay.minutes | previous_stop_delay | baseline_fallback | approved |  | False | mae | 0.6002 | 0.6354 |
| train_cancellation.canceled | logistic_spark | selected | approved |  | False | pr_auc | 0.0422 | 0.0535 |
| train_cancellation.canceled | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.0312 | 0.0417 |
| rail_accident_severity.casualty | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.6725 | 0.6981 |
| rail_accident_severity.casualty | logistic | runner_up | not_approved |  | False | pr_auc | 0.5634 | 0.5729 |
| rail_accident_severity.casualty | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.2155 | 0.2234 |
| parcel_duration.minutes | gbt_spark | selected | approved |  | False | mae | 167.7561 | 169.8924 |
| parcel_duration.minutes | ridge_spark | runner_up | not_approved |  | False | mae | 172.7513 | 174.0245 |
| parcel_duration.minutes | train_mean | baseline_fallback | approved |  | False | mae | 174.9594 | 177.2624 |
| rail_waybill_revenue.revenue_per_ton | gbt_spark | selected | approved |  | False | mae | 53.7699 | 58.04 |
| rail_waybill_revenue.revenue_per_ton | ridge_spark | runner_up | not_approved |  | False | mae | 58.9653 | 63.2949 |
| rail_waybill_revenue.revenue_per_ton | train_mean | baseline_fallback | approved |  | False | mae | 78.7116 | 83.5247 |
| vessel_next_position.east | ridge_spark | selected | not_approved |  | False | mae | 121.6475 | 121.5386 |
| vessel_next_position.east | gbt_spark | runner_up | not_approved |  | False | mae | 123.8877 | 124.2613 |
| vessel_next_position.east | constant_speed | baseline_fallback | approved |  | False | mae | 114.0432 | 115.4986 |
| vessel_next_position.north | gbt_spark | selected | not_approved |  | False | mae | 125.3208 | 118.9029 |
| vessel_next_position.north | ridge_spark | runner_up | not_approved |  | False | mae | 126.0315 | 119.101 |
| vessel_next_position.north | constant_speed | baseline_fallback | approved |  | False | mae | 117.515 | 112.7106 |
| germany_state_day.late_share | gbt_lightgbm | selected | approved |  | False | mae | 0.0351 | 0.0323 |
| germany_state_day.late_share | ridge | runner_up | not_approved |  | False | mae | 0.0372 | 0.0361 |
| germany_state_day.late_share | last_four_weeks | baseline_fallback | approved |  | False | mae | 0.0454 | 0.0395 |

<!-- section: logistics__approve__02_record_decisions -->
## Approval Decisions

### model_approval

75 row(s), first 30 shown

| task_id | model_name | role | decision | restriction | overridden | primary_metric | validation_value | evaluated_value |
|---|---|---|---|---|---|---|---|---|
| late_delivery_order.late | logistic | selected | approved_with_conditions |  | False | pr_auc | 0.1555 | 0.0728 |
| late_delivery_order.late | gbt_lightgbm | runner_up | not_approved |  | False | pr_auc | 0.1391 | 0.0979 |
| late_delivery_order.late | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.066 | 0.059 |
| train_arrival_delay.delay | logistic_spark | selected | approved |  | False | pr_auc | 0.2453 | 0.2744 |
| train_arrival_delay.delay | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.1423 | 0.1617 |
| parcel_late_completion.late | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.0542 | 0.0588 |
| parcel_late_completion.late | logistic | runner_up | not_approved |  | False | pr_auc | 0.0291 | 0.0335 |
| parcel_late_completion.late | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.017 | 0.0203 |
| train_arrival_delay.minutes | ridge_spark | selected | not_approved |  | False | mae | 0.6676 | 0.7018 |
| train_arrival_delay.minutes | previous_stop_delay | baseline_fallback | approved |  | False | mae | 0.6002 | 0.6354 |
| train_cancellation.canceled | logistic_spark | selected | approved |  | False | pr_auc | 0.0422 | 0.0535 |
| train_cancellation.canceled | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.0312 | 0.0417 |
| rail_accident_severity.casualty | gbt_lightgbm | selected | approved |  | False | pr_auc | 0.6725 | 0.6981 |
| rail_accident_severity.casualty | logistic | runner_up | not_approved |  | False | pr_auc | 0.5634 | 0.5729 |
| rail_accident_severity.casualty | base_rate | baseline_fallback | approved |  | False | pr_auc | 0.2155 | 0.2234 |
| parcel_duration.minutes | gbt_spark | selected | approved |  | False | mae | 167.7561 | 169.8924 |
| parcel_duration.minutes | ridge_spark | runner_up | not_approved |  | False | mae | 172.7513 | 174.0245 |
| parcel_duration.minutes | train_mean | baseline_fallback | approved |  | False | mae | 174.9594 | 177.2624 |
| rail_waybill_revenue.revenue_per_ton | gbt_spark | selected | approved |  | False | mae | 53.7699 | 58.04 |
| rail_waybill_revenue.revenue_per_ton | ridge_spark | runner_up | not_approved |  | False | mae | 58.9653 | 63.2949 |
| rail_waybill_revenue.revenue_per_ton | train_mean | baseline_fallback | approved |  | False | mae | 78.7116 | 83.5247 |
| vessel_next_position.east | ridge_spark | selected | not_approved |  | False | mae | 121.6475 | 121.5386 |
| vessel_next_position.east | gbt_spark | runner_up | not_approved |  | False | mae | 123.8877 | 124.2613 |
| vessel_next_position.east | constant_speed | baseline_fallback | approved |  | False | mae | 114.0432 | 115.4986 |
| vessel_next_position.north | gbt_spark | selected | not_approved |  | False | mae | 125.3208 | 118.9029 |
| vessel_next_position.north | ridge_spark | runner_up | not_approved |  | False | mae | 126.0315 | 119.101 |
| vessel_next_position.north | constant_speed | baseline_fallback | approved |  | False | mae | 117.515 | 112.7106 |
| germany_state_day.late_share | gbt_lightgbm | selected | approved |  | False | mae | 0.0351 | 0.0323 |
| germany_state_day.late_share | ridge | runner_up | not_approved |  | False | mae | 0.0372 | 0.0361 |
| germany_state_day.late_share | last_four_weeks | baseline_fallback | approved |  | False | mae | 0.0454 | 0.0395 |

<!-- section: logistics__approve__03_model_cards -->
## Model Cards

21 card(s) written to src/model_cards/logistics

<!-- section: logistics__evaluate__01_evaluate -->
## Model Evaluation

### evaluation_results

2298 row(s), first 30 shown

| task_id | model_name | stage | partition | metric | value | validation_value | n_rows | status | detail |
|---|---|---|---|---|---|---|---|---|---|
| late_delivery_order.late | base_rate | baseline | test | pr_auc | 0.059 | 0.066 | 12652 | ok | on test |
| late_delivery_order.late | base_rate | baseline | test | log_loss | 0.2265 | 0.244 | 12652 | ok | on test |
| late_delivery_order.late | base_rate | baseline | test | calibration_error | 0.0178 | 0.0108 | 12652 | ok | on test |
| late_delivery_order.late | base_rate | baseline | test | base_rate | 0.059 | 0.066 | 12652 | ok | on test |
| late_delivery_order.late | base_rate | baseline | test | pred_mean | 0.0768 | 0.0768 | 12652 | ok | on test |
| late_delivery_order.late | base_rate | baseline | test | pred_positive_share | 0.0 | 0.0 | 12652 | ok | on test |
| late_delivery_order.late | base_rate | baseline | test | pr_auc_lift | 1.0 | 1.0 | 12652 | ok | on test |
| late_delivery_order.late | base_rate | baseline | test | primary_change_relative | 0.1064 |  | 12652 | ok | on test |
| late_delivery_order.late | base_rate | baseline | test | pr_auc__month__2018-07 | 0.0453 |  | 12652 | ok | on test |
| late_delivery_order.late | base_rate | baseline | test | pr_auc__month__2018-08 | 0.0721 |  | 12652 | ok | on test |
| late_delivery_order.late | base_rate | baseline | test | pred_finite_share | 1.0 |  | 12652 | ok | on test |
| late_delivery_order.late | base_rate | baseline | test | pred_std | 0.0 |  | 12652 | ok | on test |
| late_delivery_order.late | base_rate | baseline | test | reproduced_validation_value | 0.066 |  | 12652 | ok | on test |
| late_delivery_order.late | base_rate | baseline | test | reproduction_gap_relative | 0.0 |  | 12652 | ok | on test |
| late_delivery_order.late | logistic | candidate | test | pr_auc | 0.0728 | 0.1555 | 12652 | ok | on test |
| late_delivery_order.late | logistic | candidate | test | log_loss | 0.2257 | 0.2284 | 12652 | ok | on test |
| late_delivery_order.late | logistic | candidate | test | calibration_error | 0.0155 | 0.0161 | 12652 | ok | on test |
| late_delivery_order.late | logistic | candidate | test | base_rate | 0.059 | 0.066 | 12652 | ok | on test |
| late_delivery_order.late | logistic | candidate | test | pred_mean | 0.0535 | 0.0659 | 12652 | ok | on test |
| late_delivery_order.late | logistic | candidate | test | pred_positive_share | 0.0 | 0.0 | 12652 | ok | on test |
| late_delivery_order.late | logistic | candidate | test | pr_auc_lift | 1.2354 | 2.3569 | 12652 | ok | on test |
| late_delivery_order.late | logistic | candidate | test | primary_change_relative | 0.5316 |  | 12652 | ok | on test |
| late_delivery_order.late | logistic | candidate | test | skill_primary | 0.0139 |  | 12652 | ok | on test |
| late_delivery_order.late | logistic | candidate | test | skill_primary_ci_low | 0.0078 |  | 12652 | ok | on test |
| late_delivery_order.late | logistic | candidate | test | skill_primary_ci_high | 0.0217 |  | 12652 | ok | on test |
| late_delivery_order.late | logistic | candidate | test | bootstrap_resamples_valid | 200.0 |  | 12652 | ok | on test |
| late_delivery_order.late | logistic | candidate | test | bootstrap_blocks | 12652.0 |  | 12652 | ok | on test |
| late_delivery_order.late | logistic | candidate | test | bootstrap_rows_used | 12652.0 |  | 12652 | ok | on test |
| late_delivery_order.late | logistic | candidate | test | pr_auc__month__2018-07 | 0.0657 |  | 12652 | ok | on test |
| late_delivery_order.late | logistic | candidate | test | pr_auc__month__2018-08 | 0.0802 |  | 12652 | ok | on test |

### evaluation_flags

_no rows for this run_

### evaluation_run_context

78 row(s), first 30 shown

| task_id | status | smoke | frozen_delta_version | detail | recorded_at |
|---|---|---|---|---|---|
| late_delivery_order.late | started | False | 61 |  | 2027-01-01 20:08:47.474905 |
| late_delivery_order.late | data_ready | False | 61 |  | 2027-01-01 20:08:51.119110 |
| late_delivery_order.late | finished | False | 61 | baseline_ok=True; fingerprint=5f34908cf354 | 2027-01-01 20:08:55.017276 |
| train_arrival_delay.delay | started | False | 61 |  | 2027-01-01 20:15:00.625543 |
| train_arrival_delay.delay | data_ready | False | 61 |  | 2027-01-01 20:15:04.887051 |
| train_arrival_delay.delay | finished | False | 61 | baseline_ok=True; fingerprint=74d4936780c8 | 2027-01-01 20:16:11.895879 |
| parcel_late_completion.late | started | False | 61 |  | 2027-01-01 20:16:31.805283 |
| parcel_late_completion.late | data_ready | False | 61 |  | 2027-01-01 20:16:35.602111 |
| parcel_late_completion.late | finished | False | 61 | baseline_ok=True; fingerprint=38379a29551a | 2027-01-01 20:16:48.492322 |
| train_arrival_delay.minutes | started | False | 61 |  | 2027-01-01 20:22:18.016597 |
| train_arrival_delay.minutes | data_ready | False | 61 |  | 2027-01-01 20:22:22.018644 |
| train_arrival_delay.minutes | finished | False | 61 | baseline_ok=True; fingerprint=1ad935afb098 | 2027-01-01 20:22:48.711951 |
| train_cancellation.canceled | started | False | 61 |  | 2027-01-01 20:30:05.652225 |
| train_cancellation.canceled | data_ready | False | 61 |  | 2027-01-01 20:30:09.778804 |
| train_cancellation.canceled | finished | False | 61 | baseline_ok=True; fingerprint=cba55c7275e6 | 2027-01-01 20:31:22.304143 |
| rail_accident_severity.casualty | started | False | 61 |  | 2027-01-01 20:31:34.299673 |
| rail_accident_severity.casualty | data_ready | False | 61 |  | 2027-01-01 20:31:37.829589 |
| rail_accident_severity.casualty | finished | False | 61 | baseline_ok=True; fingerprint=268a1161b322 | 2027-01-01 20:31:41.679386 |
| parcel_duration.minutes | started | False | 61 |  | 2027-01-01 20:32:13.002271 |
| parcel_duration.minutes | data_ready | False | 61 |  | 2027-01-01 20:32:16.294873 |
| parcel_duration.minutes | finished | False | 61 | baseline_ok=True; fingerprint=e37dccf8ec0e | 2027-01-01 20:32:30.543059 |
| rail_waybill_revenue.revenue_per_ton | started | False | 61 |  | 2027-01-01 20:33:29.004513 |
| rail_waybill_revenue.revenue_per_ton | data_ready | False | 61 |  | 2027-01-01 20:33:32.739533 |
| rail_waybill_revenue.revenue_per_ton | finished | False | 61 | baseline_ok=True; fingerprint=be0ea1f1ba6b | 2027-01-01 20:33:48.808568 |
| vessel_next_position.east | started | False | 61 |  | 2027-01-01 20:34:55.898634 |
| vessel_next_position.east | data_ready | False | 61 |  | 2027-01-01 20:34:59.365797 |
| vessel_next_position.east | finished | False | 61 | baseline_ok=True; fingerprint=0ec7416f352d | 2027-01-01 20:35:14.269441 |
| vessel_next_position.north | started | False | 61 |  | 2027-01-01 20:36:21.657427 |
| vessel_next_position.north | data_ready | False | 61 |  | 2027-01-01 20:36:25.490724 |
| vessel_next_position.north | finished | False | 61 | baseline_ok=True; fingerprint=1eb3cbc8f8aa | 2027-01-01 20:36:40.077772 |

<!-- section: logistics__operate__01_reference_and_monitor -->
## Reference Profiles And Monitoring

Skipped, stored at the registered and frozen version: border_trade_monthly.change (profile), border_trade_monthly.change_own_data (profile), brazil_state_day.orders (profile), brazil_state_day.orders_own_data (profile), germany_state_day.home_units (profile), germany_state_day.home_units_own_data (profile), germany_state_day.late_share (profile), germany_state_day.late_share_own_data (profile), germany_state_day.stress_day (profile), germany_state_day.stress_day_own_data (profile), home_energy_purchase_monthly.units_added (profile), home_energy_purchase_monthly.units_added_own_data (profile), late_delivery_order.late (profile), parcel_late_completion.late (profile), rail_accident_severity.casualty (profile), us_goods_flow_weekly.change (profile), us_goods_flow_weekly.change_own_data (profile). Their rows stay in the tables under the run that wrote them.

### reference_profile

40 row(s), first 30 shown

| task_id | model_name | subject | value_kind | n_rows | null_rate |
|---|---|---|---|---|---|
| rail_waybill_revenue.revenue_per_ton | gbt_spark | month | numeric | 100000 | 0.0 |
| rail_waybill_revenue.revenue_per_ton | gbt_spark | commodity_code | numeric | 100000 | 0.0003 |
| rail_waybill_revenue.revenue_per_ton | gbt_spark | commodity_group | categorical | 100000 | 0.0 |
| rail_waybill_revenue.revenue_per_ton | gbt_spark | car_type | categorical | 100000 | 0.0 |
| rail_waybill_revenue.revenue_per_ton | gbt_spark | carload_count | numeric | 100000 | 0.0 |
| rail_waybill_revenue.revenue_per_ton | gbt_spark | all_rail_intermodal | categorical | 100000 | 0.0 |
| rail_waybill_revenue.revenue_per_ton | gbt_spark | estimated_short_line_miles | numeric | 100000 | 0.0 |
| rail_waybill_revenue.revenue_per_ton | gbt_spark | interchange_count | numeric | 100000 | 0.0 |
| rail_waybill_revenue.revenue_per_ton | gbt_spark | origin_area_code | numeric | 100000 | 0.0 |
| rail_waybill_revenue.revenue_per_ton | gbt_spark | termination_area_code | numeric | 100000 | 0.0 |
| rail_waybill_revenue.revenue_per_ton | gbt_spark | diesel_price_usd_per_gallon_lag7 | numeric | 100000 | 0.0 |
| rail_waybill_revenue.revenue_per_ton | gbt_spark | __prediction__ | numeric | 100000 | 0.0 |
| train_arrival_delay.delay | logistic_spark | train_type | categorical | 100000 | 0.0 |
| train_arrival_delay.delay | logistic_spark | stop_number_on_ride | numeric | 100000 | 0.0 |
| train_arrival_delay.delay | logistic_spark | hour_of_day | numeric | 100000 | 0.0 |
| train_arrival_delay.delay | logistic_spark | place_station_category | numeric | 100000 | 0.0005 |
| train_arrival_delay.delay | logistic_spark | place_region_name | categorical | 100000 | 0.0 |
| train_arrival_delay.delay | logistic_spark | day_of_week | numeric | 100000 | 0.0 |
| train_arrival_delay.delay | logistic_spark | is_weekend | numeric | 100000 | 0.0 |
| train_arrival_delay.delay | logistic_spark | month | numeric | 100000 | 0.0 |
| train_arrival_delay.delay | logistic_spark | is_holiday | numeric | 100000 | 0.0 |
| train_arrival_delay.delay | logistic_spark | is_bridge_day | numeric | 100000 | 0.0 |
| train_arrival_delay.delay | logistic_spark | __prediction__ | numeric | 100000 | 0.0 |
| train_cancellation.canceled | logistic_spark | train_type | categorical | 100000 | 0.0 |
| train_cancellation.canceled | logistic_spark | stop_number_on_ride | numeric | 100000 | 0.0 |
| train_cancellation.canceled | logistic_spark | place_station_category | numeric | 100000 | 0.0005 |
| train_cancellation.canceled | logistic_spark | place_region_name | categorical | 100000 | 0.0 |
| train_cancellation.canceled | logistic_spark | day_of_week | numeric | 100000 | 0.0 |
| train_cancellation.canceled | logistic_spark | is_weekend | numeric | 100000 | 0.0 |
| train_cancellation.canceled | logistic_spark | month | numeric | 100000 | 0.0 |

### monitoring_results

1656 row(s), first 30 shown

| task_id | model_name | window_id | check_kind | subject | value | level |
|---|---|---|---|---|---|---|
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | trade_log_ratio_to_mean_12m_lag31d | 0.0206 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | null_rate | trade_log_ratio_to_mean_12m_lag31d | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | out_of_range | trade_log_ratio_to_mean_12m_lag31d | 0.0 | info |
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | trade_log_value_lag31d | 0.0397 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | null_rate | trade_log_value_lag31d | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | out_of_range | trade_log_value_lag31d | 0.0 | info |
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | diesel_price_usd_per_gallon_lag60d | 6.2094 | flag |
| border_trade_monthly.change | gbt_lightgbm | validation | null_rate | diesel_price_usd_per_gallon_lag60d | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | out_of_range | diesel_price_usd_per_gallon_lag60d | 0.0 | info |
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | accident_air_temperature_fahrenheit_lag60d | 2.3191 | flag |
| border_trade_monthly.change | gbt_lightgbm | validation | null_rate | accident_air_temperature_fahrenheit_lag60d | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | out_of_range | accident_air_temperature_fahrenheit_lag60d | 0.0 | info |
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | month | 0.5326 | info |
| border_trade_monthly.change | gbt_lightgbm | validation | null_rate | month | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | out_of_range | month | 0.0 | info |
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | commodity_code | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | null_rate | commodity_code | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | out_of_range | commodity_code | 0.0 | info |
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | country_code | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | null_rate | country_code | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | unseen_category | country_code | 0.0 | info |
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | trade_direction | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | null_rate | trade_direction | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | unseen_category | trade_direction | 0.0 | info |
| border_trade_monthly.change | gbt_lightgbm | validation | prediction_drift | __prediction__ | 0.0072 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | prediction_null_rate | __prediction__ | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | prediction_out_of_range | __prediction__ | 0.0002 | info |
| border_trade_monthly.change | gbt_lightgbm | held_out | feature_drift | trade_log_ratio_to_mean_12m_lag31d | 0.0304 | ok |
| border_trade_monthly.change | gbt_lightgbm | held_out | null_rate | trade_log_ratio_to_mean_12m_lag31d | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | held_out | out_of_range | trade_log_ratio_to_mean_12m_lag31d | 0.0003 | info |

### monitoring_flags

202 row(s), first 30 shown

| task_id | model_name | window_id | check_kind | subject | level | value | threshold |
|---|---|---|---|---|---|---|---|
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | diesel_price_usd_per_gallon_lag60d | flag | 6.2094 | 0.25 |
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | accident_air_temperature_fahrenheit_lag60d | flag | 2.3191 | 0.25 |
| border_trade_monthly.change | gbt_lightgbm | held_out | feature_drift | diesel_price_usd_per_gallon_lag60d | flag | 5.1212 | 0.25 |
| border_trade_monthly.change | gbt_lightgbm | held_out | feature_drift | accident_air_temperature_fahrenheit_lag60d | warning | 0.1229 | 0.1 |
| brazil_state_day.orders | poisson_gbt_lightgbm | validation | feature_drift | same_day_air_temperature_mean | flag | 0.3716 | 0.25 |
| brazil_state_day.orders | poisson_gbt_lightgbm | validation | feature_drift | same_day_air_temperature_max | warning | 0.2013 | 0.1 |
| brazil_state_day.orders | poisson_gbt_lightgbm | validation | feature_drift | same_day_wind_gust_10m_max | flag | 0.4062 | 0.25 |
| brazil_state_day.orders | poisson_gbt_lightgbm | validation | prediction_drift | __prediction__ | warning | 0.1491 | 0.1 |
| brazil_state_day.orders | poisson_gbt_lightgbm | held_out | feature_drift | is_holiday | warning | 0.1204 | 0.1 |
| brazil_state_day.orders | poisson_gbt_lightgbm | held_out | feature_drift | same_day_air_temperature_mean | flag | 0.2824 | 0.25 |
| brazil_state_day.orders | poisson_gbt_lightgbm | held_out | feature_drift | same_day_air_temperature_max | warning | 0.1204 | 0.1 |
| brazil_state_day.orders | poisson_gbt_lightgbm | held_out | feature_drift | same_day_precipitation_sum | warning | 0.2499 | 0.1 |
| brazil_state_day.orders | poisson_gbt_lightgbm | held_out | prediction_drift | __prediction__ | warning | 0.1186 | 0.1 |
| brazil_state_day.orders_own_data | poisson_gbt_lightgbm | validation | prediction_drift | __prediction__ | warning | 0.1803 | 0.1 |
| brazil_state_day.orders_own_data | poisson_gbt_lightgbm | held_out | feature_drift | is_holiday | warning | 0.1204 | 0.1 |
| brazil_state_day.orders_own_data | poisson_gbt_lightgbm | held_out | prediction_drift | __prediction__ | warning | 0.1327 | 0.1 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | same_day_mean_air_temperature_degc | flag | 2.2472 | 0.25 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | same_day_min_air_temperature_degc | flag | 2.5862 | 0.25 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | same_day_max_air_temperature_degc | flag | 1.7903 | 0.25 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | same_day_national_sunshine_duration_minutes | flag | 0.2616 | 0.25 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | day_ahead_power_price_eur_per_mwh | warning | 0.2416 | 0.1 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | national_consumption_mwh_lag2 | flag | 0.6933 | 0.25 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | national_power_price_eur_per_mwh_lag2 | flag | 0.2579 | 0.25 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | national_consumption_mwh_lag7 | flag | 0.6841 | 0.25 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | national_power_price_eur_per_mwh_lag7 | warning | 0.2484 | 0.1 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | home_units_added_lag28 | warning | 0.1713 | 0.1 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | late_share_mean_28d_lag2 | warning | 0.1196 | 0.1 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | home_units_added_mean_28d_lag28 | flag | 0.4182 | 0.25 |
| germany_state_day.home_units | poisson_gbt_lightgbm | held_out | feature_drift | same_day_mean_air_temperature_degc | flag | 1.9507 | 0.25 |
| germany_state_day.home_units | poisson_gbt_lightgbm | held_out | feature_drift | same_day_min_air_temperature_degc | flag | 1.3683 | 0.25 |

### model_predictions

1567466 row(s), first 30 shown

| task_id | model_name | window_id | row_key | prediction |
|---|---|---|---|---|
| parcel_late_completion.late | gbt_lightgbm | validation | 2944ce4dc404e73821eedc787fb3ccf3c3c621b92a906577b79695d9a3fd020c | 0.0157 |
| parcel_late_completion.late | gbt_lightgbm | validation | 702a2a0e5728be400f0833b69c36912b10c85645ee5454517ca05bd1396a0e82 | 0.0105 |
| parcel_late_completion.late | gbt_lightgbm | validation | 0757ef11cc06361dd60cb8f49966c98998763db0263eaafbd171d68492327aa2 | 0.0116 |
| parcel_late_completion.late | gbt_lightgbm | validation | 9b1bb5b0d1b82d7a79c467b1cef7d3b43915cf2818b45a04aa165f36dbed84fc | 0.0057 |
| parcel_late_completion.late | gbt_lightgbm | validation | fbcee69db7c7bb72555920896daf477d4003b2a14e888a6da27129ffeab5227d | 0.0227 |
| parcel_late_completion.late | gbt_lightgbm | validation | 44b32862316aaddf24478cadbe7306ec45c99fd8995cd541a487374d111d7901 | 0.0128 |
| parcel_late_completion.late | gbt_lightgbm | validation | bd32e95e97c1d610c6f8ef7b075e918c5d2a394b2797b248537b0e5e3ae1b72d | 0.0202 |
| parcel_late_completion.late | gbt_lightgbm | validation | de28380c8e231d4652906c461f94ca83fceffddff5a6b02670d9d8dd2e04a5c4 | 0.0121 |
| parcel_late_completion.late | gbt_lightgbm | validation | 44bfdb430eae684de2d7939670cdb1387f4f0c71960b28d802edaa3a8548e00d | 0.0153 |
| parcel_late_completion.late | gbt_lightgbm | validation | ec03d0c108015340d5d92b20cc31f8a729a65f043908a03f4d21c36d95220b4b | 0.0124 |
| parcel_late_completion.late | gbt_lightgbm | validation | a8daf2cbd04c51fc713a30c2a5e9b65e17ac7d2c9a0a6d096c2e3e829cfc9573 | 0.0124 |
| parcel_late_completion.late | gbt_lightgbm | validation | fb5a25dc9762061fc575c089bcb0f0f2f30bfd0ade0af4713d54af8ff9557905 | 0.0107 |
| parcel_late_completion.late | gbt_lightgbm | validation | 9d1fc4396bdd4abaef3b051c1f320f98aafdae482bc1faa2ec7802bef86a0b02 | 0.0238 |
| parcel_late_completion.late | gbt_lightgbm | validation | 33aa6e2c617f2f793945228bff21437c033181e2e4b723ffc8e06c298d188cb0 | 0.0126 |
| parcel_late_completion.late | gbt_lightgbm | validation | 5ff37475d14c8757ffd9390562538962676540ff2da2ff36e5f719238e56cdcd | 0.0033 |
| parcel_late_completion.late | gbt_lightgbm | validation | e9acc0881eb2f2e8ec64361bca7dfb313fa1b8fe007128e619d6ecd147d00b0f | 0.0064 |
| parcel_late_completion.late | gbt_lightgbm | validation | cf392f8ff89d12a4a52ba97ec884ca9652483bb942dbe22000d735b5e43cac80 | 0.0153 |
| parcel_late_completion.late | gbt_lightgbm | validation | 6b77748997a8258b4dec42e1d594b17a725067aa254c13ab513bca1183bba6d7 | 0.0166 |
| parcel_late_completion.late | gbt_lightgbm | validation | 4982eb0fa1c5aab3128421d56797973e01cc663b4ee8d8f388db22360ce81d64 | 0.0162 |
| parcel_late_completion.late | gbt_lightgbm | validation | 9a618249b42ab3f738bb44ce09893f5c77ec2b82920507f5d972f79fd6cffaad | 0.0335 |
| parcel_late_completion.late | gbt_lightgbm | validation | b7caaa1e59b40bac449072cfc324cd89b50dc3facd2e06ce2d0000e4ba1cd0bb | 0.0111 |
| parcel_late_completion.late | gbt_lightgbm | validation | d7d7948c249b36adf7118617705a1c3086d3efadb2bb6ac109fc1e8391a8747a | 0.0107 |
| parcel_late_completion.late | gbt_lightgbm | validation | 96c164d23e006cfeba6df35bc0bb61fc4d28639f83b5a2830ef3cf8cf20147cf | 0.0113 |
| parcel_late_completion.late | gbt_lightgbm | validation | 07ab75616df8549873545d9d90db31c4193a9e92aab19bc7ce5c944cf6fc4d49 | 0.0074 |
| parcel_late_completion.late | gbt_lightgbm | validation | 97388d2186fd887e1a68d759322e8fa036bc9337a1cc6a38d4dc4fe1f98956e8 | 0.0068 |
| parcel_late_completion.late | gbt_lightgbm | validation | 9247754fdd7f8690f85067a7f4642502b1a57f24d89604fa80bbd150f9c7ccd0 | 0.0113 |
| parcel_late_completion.late | gbt_lightgbm | validation | 2f87fe54e3b4d263cede138b36ed59f874905f38fc02ee90d67a4d44d1d710b3 | 0.0063 |
| parcel_late_completion.late | gbt_lightgbm | validation | cee7f1b7efca6b90c4d9c0079247ca025f1e7da422693319ec97d0843bf73ec7 | 0.0075 |
| parcel_late_completion.late | gbt_lightgbm | validation | 2efa2bec780327d71af1ecd00d441bdc8d83b637b338e3c4effc95113f08d0fb | 0.0113 |
| parcel_late_completion.late | gbt_lightgbm | validation | bba11269291c9962fd723e35c64732449510b805fa700bad72b48951dc7c2f09 | 0.0113 |

<!-- section: logistics__operate__02_performance_and_triggers -->
## Performance And Triggers

### monitoring_results

1677 row(s), first 30 shown

| task_id | model_name | window_id | check_kind | subject | value | level |
|---|---|---|---|---|---|---|
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | trade_log_ratio_to_mean_12m_lag31d | 0.0206 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | null_rate | trade_log_ratio_to_mean_12m_lag31d | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | out_of_range | trade_log_ratio_to_mean_12m_lag31d | 0.0 | info |
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | trade_log_value_lag31d | 0.0397 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | null_rate | trade_log_value_lag31d | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | out_of_range | trade_log_value_lag31d | 0.0 | info |
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | diesel_price_usd_per_gallon_lag60d | 6.2094 | flag |
| border_trade_monthly.change | gbt_lightgbm | validation | null_rate | diesel_price_usd_per_gallon_lag60d | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | out_of_range | diesel_price_usd_per_gallon_lag60d | 0.0 | info |
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | accident_air_temperature_fahrenheit_lag60d | 2.3191 | flag |
| border_trade_monthly.change | gbt_lightgbm | validation | null_rate | accident_air_temperature_fahrenheit_lag60d | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | out_of_range | accident_air_temperature_fahrenheit_lag60d | 0.0 | info |
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | month | 0.5326 | info |
| border_trade_monthly.change | gbt_lightgbm | validation | null_rate | month | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | out_of_range | month | 0.0 | info |
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | commodity_code | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | null_rate | commodity_code | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | out_of_range | commodity_code | 0.0 | info |
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | country_code | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | null_rate | country_code | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | unseen_category | country_code | 0.0 | info |
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | trade_direction | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | null_rate | trade_direction | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | unseen_category | trade_direction | 0.0 | info |
| border_trade_monthly.change | gbt_lightgbm | validation | prediction_drift | __prediction__ | 0.0072 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | prediction_null_rate | __prediction__ | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | validation | prediction_out_of_range | __prediction__ | 0.0002 | info |
| border_trade_monthly.change | gbt_lightgbm | held_out | feature_drift | trade_log_ratio_to_mean_12m_lag31d | 0.0304 | ok |
| border_trade_monthly.change | gbt_lightgbm | held_out | null_rate | trade_log_ratio_to_mean_12m_lag31d | 0.0 | ok |
| border_trade_monthly.change | gbt_lightgbm | held_out | out_of_range | trade_log_ratio_to_mean_12m_lag31d | 0.0003 | info |

### monitoring_flags

205 row(s), first 30 shown

| task_id | model_name | window_id | check_kind | subject | level | value | threshold |
|---|---|---|---|---|---|---|---|
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | diesel_price_usd_per_gallon_lag60d | flag | 6.2094 | 0.25 |
| border_trade_monthly.change | gbt_lightgbm | validation | feature_drift | accident_air_temperature_fahrenheit_lag60d | flag | 2.3191 | 0.25 |
| border_trade_monthly.change | gbt_lightgbm | held_out | feature_drift | diesel_price_usd_per_gallon_lag60d | flag | 5.1212 | 0.25 |
| border_trade_monthly.change | gbt_lightgbm | held_out | feature_drift | accident_air_temperature_fahrenheit_lag60d | warning | 0.1229 | 0.1 |
| brazil_state_day.orders | poisson_gbt_lightgbm | validation | feature_drift | same_day_air_temperature_mean | flag | 0.3716 | 0.25 |
| brazil_state_day.orders | poisson_gbt_lightgbm | validation | feature_drift | same_day_air_temperature_max | warning | 0.2013 | 0.1 |
| brazil_state_day.orders | poisson_gbt_lightgbm | validation | feature_drift | same_day_wind_gust_10m_max | flag | 0.4062 | 0.25 |
| brazil_state_day.orders | poisson_gbt_lightgbm | validation | prediction_drift | __prediction__ | warning | 0.1491 | 0.1 |
| brazil_state_day.orders | poisson_gbt_lightgbm | held_out | feature_drift | is_holiday | warning | 0.1204 | 0.1 |
| brazil_state_day.orders | poisson_gbt_lightgbm | held_out | feature_drift | same_day_air_temperature_mean | flag | 0.2824 | 0.25 |
| brazil_state_day.orders | poisson_gbt_lightgbm | held_out | feature_drift | same_day_air_temperature_max | warning | 0.1204 | 0.1 |
| brazil_state_day.orders | poisson_gbt_lightgbm | held_out | feature_drift | same_day_precipitation_sum | warning | 0.2499 | 0.1 |
| brazil_state_day.orders | poisson_gbt_lightgbm | held_out | prediction_drift | __prediction__ | warning | 0.1186 | 0.1 |
| brazil_state_day.orders_own_data | poisson_gbt_lightgbm | validation | prediction_drift | __prediction__ | warning | 0.1803 | 0.1 |
| brazil_state_day.orders_own_data | poisson_gbt_lightgbm | held_out | feature_drift | is_holiday | warning | 0.1204 | 0.1 |
| brazil_state_day.orders_own_data | poisson_gbt_lightgbm | held_out | prediction_drift | __prediction__ | warning | 0.1327 | 0.1 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | same_day_mean_air_temperature_degc | flag | 2.2472 | 0.25 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | same_day_min_air_temperature_degc | flag | 2.5862 | 0.25 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | same_day_max_air_temperature_degc | flag | 1.7903 | 0.25 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | same_day_national_sunshine_duration_minutes | flag | 0.2616 | 0.25 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | day_ahead_power_price_eur_per_mwh | warning | 0.2416 | 0.1 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | national_consumption_mwh_lag2 | flag | 0.6933 | 0.25 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | national_power_price_eur_per_mwh_lag2 | flag | 0.2579 | 0.25 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | national_consumption_mwh_lag7 | flag | 0.6841 | 0.25 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | national_power_price_eur_per_mwh_lag7 | warning | 0.2484 | 0.1 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | home_units_added_lag28 | warning | 0.1713 | 0.1 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | late_share_mean_28d_lag2 | warning | 0.1196 | 0.1 |
| germany_state_day.home_units | poisson_gbt_lightgbm | validation | feature_drift | home_units_added_mean_28d_lag28 | flag | 0.4182 | 0.25 |
| germany_state_day.home_units | poisson_gbt_lightgbm | held_out | feature_drift | same_day_mean_air_temperature_degc | flag | 1.9507 | 0.25 |
| germany_state_day.home_units | poisson_gbt_lightgbm | held_out | feature_drift | same_day_min_air_temperature_degc | flag | 1.3683 | 0.25 |

### monitoring_triggers

19 row(s)

| task_id | model_name | trigger_kind | source | condition | value | threshold |
|---|---|---|---|---|---|---|
| brazil_state_day.orders | poisson_gbt_lightgbm | performance_degradation | R04 | primary metric +28.6% worse than on validation; revalidate on newer data before relying on it | 0.2857 | 0.2 |
| brazil_state_day.orders | poisson_gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 0.4062 | 0.25 |
| late_delivery_order.late | logistic | performance_degradation | R04 | primary metric +53.2% worse than on validation; revalidate on newer data before relying on it | 0.5316 | 0.2 |
| late_delivery_order.late | logistic | drift_flag | monitoring | a drift or input-quality check reached the flag level | 0.9154 | 0.25 |
| brazil_state_day.orders_own_data | poisson_gbt_lightgbm | performance_degradation | R04 | primary metric +22.1% worse than on validation; revalidate on newer data before relying on it | 0.2211 | 0.2 |
| germany_state_day.home_units_own_data | poisson_gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 0.4182 | 0.25 |
| home_energy_purchase_monthly.units_added_own_data | ridge | drift_flag | monitoring | a drift or input-quality check reached the flag level | 3.9668 | 0.25 |
| germany_state_day.home_units | poisson_gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 2.5862 | 0.25 |
| us_goods_flow_weekly.change_own_data | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 0.6749 | 0.25 |
| rail_waybill_revenue.revenue_per_ton | gbt_spark | drift_flag | monitoring | a drift or input-quality check reached the flag level | 4.9842 | 0.25 |
| home_energy_purchase_monthly.units_added | ridge | drift_flag | monitoring | a drift or input-quality check reached the flag level | 3.9668 | 0.25 |
| us_goods_flow_weekly.change | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 8.6111 | 5.0 |
| border_trade_monthly.change | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 6.2094 | 0.25 |
| germany_state_day.late_share_own_data | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 0.3144 | 0.25 |
| germany_state_day.stress_day_own_data | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 0.3057 | 0.25 |
| germany_state_day.stress_day | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 56.2385 | 5.0 |
| germany_state_day.late_share | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 57.0048 | 5.0 |
| train_cancellation.canceled | logistic_spark | drift_flag | monitoring | a drift or input-quality check reached the flag level | 0.4279 | 0.25 |
| rail_accident_severity.casualty | gbt_lightgbm | drift_flag | monitoring | a drift or input-quality check reached the flag level | 0.3171 | 0.25 |

<!-- section: logistics__register__01_register_models -->
## Register Models

### model_registry

_no rows for this run_

<!-- section: logistics__register__02_reproducibility -->
## Reproducibility Check

Skipped, passed earlier at the same version on this processor type: late_delivery_order.late (logistic), late_delivery_order.late (base_rate), train_arrival_delay.delay (logistic_spark), train_arrival_delay.delay (base_rate), parcel_late_completion.late (gbt_lightgbm), parcel_late_completion.late (base_rate), train_cancellation.canceled (logistic_spark), train_cancellation.canceled (base_rate), rail_accident_severity.casualty (gbt_lightgbm), rail_accident_severity.casualty (base_rate), parcel_duration.minutes (gbt_spark), parcel_duration.minutes (train_mean), rail_waybill_revenue.revenue_per_ton (gbt_spark), rail_waybill_revenue.revenue_per_ton (train_mean), germany_state_day.late_share (gbt_lightgbm), germany_state_day.late_share (last_four_weeks), germany_state_day.late_share_own_data (gbt_lightgbm), germany_state_day.late_share_own_data (last_four_weeks), germany_state_day.home_units (poisson_gbt_lightgbm), germany_state_day.home_units (four_weeks_before), germany_state_day.home_units_own_data (poisson_gbt_lightgbm), germany_state_day.home_units_own_data (four_weeks_before), germany_state_day.stress_day (gbt_lightgbm), germany_state_day.stress_day (base_rate), germany_state_day.stress_day_own_data (gbt_lightgbm), germany_state_day.stress_day_own_data (base_rate), us_goods_flow_weekly.change (gbt_lightgbm), us_goods_flow_weekly.change (no_change), us_goods_flow_weekly.change_own_data (gbt_lightgbm), us_goods_flow_weekly.change_own_data (no_change), border_trade_monthly.change (gbt_lightgbm), border_trade_monthly.change (no_change), border_trade_monthly.change_own_data (gbt_lightgbm), border_trade_monthly.change_own_data (no_change), brazil_state_day.orders (poisson_gbt_lightgbm), brazil_state_day.orders (week_before), brazil_state_day.orders_own_data (poisson_gbt_lightgbm), brazil_state_day.orders_own_data (week_before), home_energy_purchase_monthly.units_added (ridge), home_energy_purchase_monthly.units_added (last_three_months), home_energy_purchase_monthly.units_added_own_data (ridge), home_energy_purchase_monthly.units_added_own_data (last_three_months). Their rows stay in the tables under the run that wrote them.

### registry_check

_no rows for this run_

<!-- section: logistics__setup__02_model_setup -->
## Model Setup

### evaluation_spec

11 row(s)

| dataset_id | spec_key | spec_value |
|---|---|---|
| evaluation | scoring_rule | models scored as stored, no refit, no re-selection |
| evaluation | bootstrap_resamples | 200 |
| evaluation | bootstrap_seed | 43 |
| evaluation | interval_flag | skill interval includes zero |
| evaluation | degradation_flag_relative | 0.2 |
| evaluation | min_bootstrap_blocks | 5 |
| evaluation | reproduction_tolerance_relative | 1e-06 |
| evaluation | prediction_range_share_flag | 0.1 |
| evaluation | min_segment_rows | 30 |
| evaluation | injection_seed | 43 |
| evaluation | reconstruction_event_seed | 43 |

### approval_spec

15 row(s)

| rule_id | rule_class | parameter | parameter_value |
|---|---|---|---|
| R01 | selection |  |  |
| R02 | conditional |  |  |
| R03 | blocking |  |  |
| R04 | conditional | degradation_relative | 0.2 |
| R05 | blocking | min_rows | 30 |
| R05 | blocking | min_blocks | 5 |
| R06 | restriction |  |  |
| R07 | segment |  |  |
| R08 | conditional | coverage_target | 0.8 |
| R08 | conditional | coverage_tolerance | 0.1 |
| R09 | restriction |  |  |
| R10 | disclosure |  |  |
| R11 | conditional |  |  |
| R12 | conditional |  |  |
| R15 | blocking |  |  |

### monitoring_spec

6 row(s)

| parameter | parameter_value |
|---|---|
| psi_warning | 0.10 |
| psi_flag | 0.25 |
| null_rate_increase_pp | 5.0 |
| reference_bins | 10 |
| max_window_rows | 100000 |
| max_categories | 20 |

<!-- section: logistics__train__01_train -->
## Model Training

Skipped, finished earlier with the same data and settings: late_delivery_order.late, parcel_late_completion.late. Their rows stay in the tables under the run that wrote them.
Skipped, stored before the task was interrupted: train_arrival_delay.delay (logistic_spark), train_arrival_delay.minutes (ridge_spark). Their rows stay in the tables under the run that wrote them.

### candidate_results

520 row(s), first 30 shown

| task_id | model_name | family | stage | partition | metric | value | n_rows | status | detail |
|---|---|---|---|---|---|---|---|---|---|
| train_arrival_delay.delay | base_rate | baseline | baseline | validation | pr_auc | 0.1423 | 39088261 | ok | seconds=1.3; fingerprint=c4ca216ad5f7 |
| train_arrival_delay.delay | base_rate | baseline | baseline | validation | log_loss | 0.4105 | 39088261 | ok | seconds=1.3; fingerprint=c4ca216ad5f7 |
| train_arrival_delay.delay | base_rate | baseline | baseline | validation | calibration_error | 0.0187 | 39088261 | ok | seconds=1.3; fingerprint=c4ca216ad5f7 |
| train_arrival_delay.delay | base_rate | baseline | baseline | validation | base_rate | 0.1423 | 39088261 | ok | seconds=1.3; fingerprint=c4ca216ad5f7 |
| train_arrival_delay.delay | base_rate | baseline | baseline | validation | pred_mean | 0.161 | 39088261 | ok | seconds=1.3; fingerprint=c4ca216ad5f7 |
| train_arrival_delay.delay | base_rate | baseline | baseline | validation | pred_positive_share | 0.0 | 39088261 | ok | seconds=1.3; fingerprint=c4ca216ad5f7 |
| train_arrival_delay.delay | base_rate | baseline | baseline | validation | pr_auc_lift | 1.0 | 39088261 | ok | seconds=1.3; fingerprint=c4ca216ad5f7 |
| train_arrival_delay.delay | gbt_spark | tabular | candidate | validation |  |  |  | failed | fit_version=1; BoostingTooSlow: estimated 21804 s for 300 trees (284 s for 1 tree, 428 s for 3), probe 711 s, limit 7200 s |
| train_arrival_delay.minutes | previous_stop_delay | baseline | baseline | validation | mae | 0.6002 | 39087585 | ok | seconds=1.3; fingerprint=9f0774a723c6 |
| train_arrival_delay.minutes | previous_stop_delay | baseline | baseline | validation | rmse | 2.0116 | 39087585 | ok | seconds=1.3; fingerprint=9f0774a723c6 |
| train_arrival_delay.minutes | previous_stop_delay | baseline | baseline | validation | mean_error | 0.0489 | 39087585 | ok | seconds=1.3; fingerprint=9f0774a723c6 |
| train_arrival_delay.minutes | previous_stop_delay | baseline | baseline | validation | mean_error_relative | 0.0164 | 39087585 | ok | seconds=1.3; fingerprint=9f0774a723c6 |
| train_arrival_delay.minutes | previous_stop_delay | baseline | baseline | validation | pred_std_ratio | 0.9678 | 39087585 | ok | seconds=1.3; fingerprint=9f0774a723c6 |
| train_arrival_delay.minutes | gbt_spark | tabular | candidate | validation |  |  |  | failed | fit_version=1; BoostingTooSlow: estimated 23508 s for 300 trees (279 s for 1 tree, 435 s for 3), probe 714 s, limit 7200 s |
| train_cancellation.canceled | base_rate | baseline | baseline | validation | pr_auc | 0.0312 | 44286533 | ok | seconds=1.3; fingerprint=8e7f8d04433d |
| train_cancellation.canceled | base_rate | baseline | baseline | validation | log_loss | 0.1403 | 44286533 | ok | seconds=1.3; fingerprint=8e7f8d04433d |
| train_cancellation.canceled | base_rate | baseline | baseline | validation | calibration_error | 0.01 | 44286533 | ok | seconds=1.3; fingerprint=8e7f8d04433d |
| train_cancellation.canceled | base_rate | baseline | baseline | validation | base_rate | 0.0312 | 44286533 | ok | seconds=1.3; fingerprint=8e7f8d04433d |
| train_cancellation.canceled | base_rate | baseline | baseline | validation | pred_mean | 0.0412 | 44286533 | ok | seconds=1.3; fingerprint=8e7f8d04433d |
| train_cancellation.canceled | base_rate | baseline | baseline | validation | pred_positive_share | 0.0 | 44286533 | ok | seconds=1.3; fingerprint=8e7f8d04433d |
| train_cancellation.canceled | base_rate | baseline | baseline | validation | pr_auc_lift | 1.0 | 44286533 | ok | seconds=1.3; fingerprint=8e7f8d04433d |
| train_cancellation.canceled | logistic_spark | tabular | candidate | validation | pr_auc | 0.0422 | 44286533 | ok | seconds=657.6; fingerprint=8e7f8d04433d |
| train_cancellation.canceled | logistic_spark | tabular | candidate | validation | log_loss | 0.1388 | 44286533 | ok | seconds=657.6; fingerprint=8e7f8d04433d |
| train_cancellation.canceled | logistic_spark | tabular | candidate | validation | calibration_error | 0.0057 | 44286533 | ok | seconds=657.6; fingerprint=8e7f8d04433d |
| train_cancellation.canceled | logistic_spark | tabular | candidate | validation | base_rate | 0.0312 | 44286533 | ok | seconds=657.6; fingerprint=8e7f8d04433d |
| train_cancellation.canceled | logistic_spark | tabular | candidate | validation | pred_mean | 0.0369 | 44286533 | ok | seconds=657.6; fingerprint=8e7f8d04433d |
| train_cancellation.canceled | logistic_spark | tabular | candidate | validation | pred_positive_share | 0.0 | 44286533 | ok | seconds=657.6; fingerprint=8e7f8d04433d |
| train_cancellation.canceled | logistic_spark | tabular | candidate | validation | pr_auc_lift | 1.3526 | 44286533 | ok | seconds=657.6; fingerprint=8e7f8d04433d |
| train_cancellation.canceled | logistic_spark | tabular | candidate | validation | train_log_loss | 0.167 | 44286533 | ok | seconds=657.6; fingerprint=8e7f8d04433d |
| train_cancellation.canceled | logistic_spark | tabular | candidate | validation | train_pr_auc | 0.0728 | 44286533 | ok | seconds=657.6; fingerprint=8e7f8d04433d |

### task_run_context

72 row(s), first 30 shown

| task_id | status | smoke | frozen_delta_version | detail | recorded_at |
|---|---|---|---|---|---|
| train_arrival_delay.delay | started | False | 61 |  | 2026-12-31 12:24:01.203955 |
| train_arrival_delay.delay | data_ready | False | 61 |  | 2026-12-31 12:26:26.760547 |
| train_arrival_delay.delay | finished | False | 61 | baseline_ok=True; fingerprint=c4ca216ad5f7 | 2026-12-31 12:38:26.981859 |
| train_arrival_delay.minutes | started | False | 61 |  | 2026-12-31 12:38:35.855499 |
| train_arrival_delay.minutes | data_ready | False | 61 |  | 2026-12-31 12:41:29.942731 |
| train_arrival_delay.minutes | finished | False | 61 | baseline_ok=True; fingerprint=9f0774a723c6 | 2026-12-31 12:53:32.318550 |
| train_cancellation.canceled | started | False | 61 |  | 2026-12-31 12:53:37.561418 |
| train_cancellation.canceled | data_ready | False | 61 |  | 2026-12-31 12:55:39.992480 |
| train_cancellation.canceled | finished | False | 61 | baseline_ok=True; fingerprint=8e7f8d04433d | 2026-12-31 13:22:56.425658 |
| rail_accident_severity.casualty | started | False | 61 |  | 2026-12-31 13:23:01.669469 |
| rail_accident_severity.casualty | data_ready | False | 61 |  | 2026-12-31 13:23:19.248360 |
| rail_accident_severity.casualty | finished | False | 61 | baseline_ok=True; fingerprint=6c9eb7641a54 | 2026-12-31 13:24:19.583476 |
| parcel_duration.minutes | started | False | 61 |  | 2026-12-31 13:24:25.286148 |
| parcel_duration.minutes | data_ready | False | 61 |  | 2026-12-31 13:25:24.687600 |
| parcel_duration.minutes | finished | False | 61 | baseline_ok=True; fingerprint=bce9121b5dc8 | 2026-12-31 13:28:14.065089 |
| rail_waybill_revenue.revenue_per_ton | started | False | 61 |  | 2026-12-31 13:28:18.532664 |
| rail_waybill_revenue.revenue_per_ton | data_ready | False | 61 |  | 2026-12-31 13:29:36.732305 |
| rail_waybill_revenue.revenue_per_ton | finished | False | 61 | baseline_ok=True; fingerprint=d66e7afe0273 | 2026-12-31 13:32:44.612439 |
| vessel_next_position.east | started | False | 61 |  | 2026-12-31 13:32:49.201948 |
| vessel_next_position.east | data_ready | False | 61 |  | 2026-12-31 13:34:26.605705 |
| vessel_next_position.east | finished | False | 61 | baseline_ok=True; fingerprint=5fcd367c9c12 | 2026-12-31 13:38:00.230330 |
| vessel_next_position.north | started | False | 61 |  | 2026-12-31 13:38:18.105813 |
| vessel_next_position.north | data_ready | False | 61 |  | 2026-12-31 13:40:23.367925 |
| vessel_next_position.north | finished | False | 61 | baseline_ok=True; fingerprint=17caeba504db | 2026-12-31 13:42:41.840032 |
| germany_state_day.late_share | started | False | 23 |  | 2026-12-31 13:42:46.565249 |
| germany_state_day.late_share | data_ready | False | 23 |  | 2026-12-31 13:42:52.953934 |
| germany_state_day.late_share | finished | False | 23 | baseline_ok=True; fingerprint=fd3417c8e1d3 | 2026-12-31 13:43:11.308874 |
| germany_state_day.late_share_own_data | started | False | 23 |  | 2026-12-31 13:43:17.969341 |
| germany_state_day.late_share_own_data | data_ready | False | 23 |  | 2026-12-31 13:43:23.713351 |
| germany_state_day.late_share_own_data | finished | False | 23 | baseline_ok=True; fingerprint=b40e731bbfa6 | 2026-12-31 13:43:36.306962 |
