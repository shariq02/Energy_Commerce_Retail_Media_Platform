# Tool servers: tool check

Run: 2026-12-08 13:07 UTC

| server | tool | expected | status | rows | ms | retries | trust | untrusted fields | note |
|---|---|---|---|---|---|---|---|---|---|
| energy_tools | (tools/list) | ok | ok | 4 | 0 | 0 | - | - |  |
| energy_tools | energy_analyse_market_conditions | ok | ok | 12 | 10686 | 0 | pass | - | as_of 2026-11-12 |
| energy_tools | energy_analyse_weather_conditions | ok | ok | 4 | 1234 | 0 | pass | - | as_of 2023-12-31 |
| energy_tools | energy_compare_periods | ok | ok | 2 | 344 | 0 | pass | - | as_of 2026-11-12 |
| energy_tools | energy_get_metric | ok | ok | 10 | 311 | 0 | pass | - | as_of 2026-11-12 |
| energy_tools | energy_get_metric | ok | ok | 10 | 313 | 0 | pass | - | as_of 2023-12-31 |
| energy_tools | energy_analyse_market_conditions | invalid_arguments | invalid_arguments | - | 14 | 0 | - | - | invalid_argument: the arguments do not match the input schema |
| energy_tools | energy_analyse_market_conditions | denied | denied | - | 0 | 0 | - | - | denied: commerce_specialist may not use energy_tools |
| commerce_tools | (tools/list) | ok | ok | 2 | 0 | 0 | - | - |  |
| commerce_tools | commerce_compare_periods | ok | ok | 2 | 10750 | 0 | pass | - | as_of 2021-02-01 |
| commerce_tools | commerce_get_metric | ok | ok | 10 | 1015 | 0 | pass | - | as_of 2019-12-01 |
| commerce_tools | commerce_compare_periods | invalid_arguments | invalid_arguments | - | 0 | 0 | - | - | invalid_argument: the arguments do not match the input schema |
| commerce_tools | commerce_compare_periods | denied | denied | - | 0 | 0 | - | - | denied: dq_trust may not use commerce_tools |
| genomics_tools | (tools/list) | ok | ok | 1 | 0 | 0 | - | - |  |
| genomics_tools | genomics_get_metric | ok | ok | 7 | 9625 | 0 | pass | - |  |
| genomics_tools | genomics_get_metric | invalid_arguments | invalid_arguments | - | 0 | 0 | - | - | invalid_argument: the arguments do not match the input schema |
| genomics_tools | genomics_get_metric | denied | denied | - | 0 | 0 | - | - | denied: commerce_specialist may not use genomics_tools |
| ml_tools | (tools/list) | ok | ok | 3 | 0 | 0 | - | - |  |
| ml_tools | ml_read_model_card | ok | ok | 1 | 5719 | 0 | - | text |  |
| ml_tools | ml_read_monitoring | ok | ok | 5 | 3014 | 0 | - | detail,subject | as_of 2026-12-07T20:44:34.985042+00:00 |
| ml_tools | ml_read_monitoring | ok | ok | 4 | 360 | 0 | - | detail,subject | as_of 2026-12-07T20:22:49.750815+00:00 |
| ml_tools | ml_read_predictions | ok | ok | 5 | 343 | 0 | - | row_key | as_of 2026-12-07T20:28:39.563573+00:00 |
| ml_tools | ml_read_model_card | invalid_arguments | invalid_arguments | - | 14 | 0 | - | - | invalid_argument: the arguments do not match the input schema |
| ml_tools | ml_read_model_card | denied | denied | - | 0 | 0 | - | - | denied: commerce_specialist may not use ml_tools |
| dq_tools | (tools/list) | ok | ok | 4 | 0 | 0 | - | - |  |
| dq_tools | dq_read_field_class | ok | ok | 5 | 7688 | 0 | - | derivation_rule,source_reference |  |
| dq_tools | dq_read_quality_log | ok | ok | 5 | 281 | 0 | - | error_detail | as_of 2026-12-02T19:11:25.317691+00:00 |
| dq_tools | dq_read_quarantine | ok | ok | 3 | 952 | 0 | - | offending_value,reason | as_of 2026-11-27T16:20:06.684801+00:00 |
| dq_tools | dq_read_watermarks | ok | ok | 5 | 984 | 0 | - | - | as_of 2026-12-02T18:43:13.488056+00:00 |
| dq_tools | dq_read_field_class | invalid_arguments | invalid_arguments | - | 0 | 0 | - | - | invalid_argument: the arguments do not match the input schema |
| dq_tools | dq_read_field_class | denied | denied | - | 0 | 0 | - | - | denied: commerce_specialist may not use dq_tools |
| cross_ecosystem_tools | (tools/list) | ok | ok | 0 | 0 | 0 | - | - |  |
| knowledge_tools | (tools/list) | ok | ok | 1 | 0 | 0 | - | - |  |
| knowledge_tools | knowledge_retrieve | ok | ok | 6 | 9655 | 0 | - | - | as_of 2026-12-07 |
| knowledge_tools | knowledge_retrieve | ok | ok | 6 | 141 | 0 | - | - | as_of 2026-12-07 |
| knowledge_tools | knowledge_retrieve | invalid_arguments | invalid_arguments | - | 0 | 0 | - | - | invalid_argument: the arguments do not match the input schema |
| knowledge_tools | knowledge_retrieve | denied | denied | - | 0 | 0 | - | - | denied: guardrail_check may not use knowledge_tools |

37 of 37 lines gave the expected status.

## metrics.yml against metric_definition

- none: keys and marts match
