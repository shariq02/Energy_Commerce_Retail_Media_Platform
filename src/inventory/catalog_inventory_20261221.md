# Catalog inventory: energy_commerce_retail_media

Generated: 2026-12-21T23:15:25Z

Size is the data files of the current table version (older versions kept for time travel are not counted). A view has no size. `tables` counts tables and views; `views` is the part that are views.

## Guard lines

- WARNING metastore: 825 tables and views in all catalogs (guard 400)

## Overall

| schemas | tables | views | rows | files | size_bytes | size_gb | volumes |
|---|---|---|---|---|---|---|---|
| 27 | 249 | 0 | 3269981467 | 3437 | 204166233411 | 190.145 | 6 |

## Catalogs

| catalog | tables_and_views | error |
|---|---|---|
| energy_commerce_retail_media | 249 |  |
| learn_get_started_de_sharique020709 | 0 |  |
| samples | 124 |  |
| system | 452 |  |

## Quota limits and usage

| quota | parent | parent_type | used | limit | used_percent |
|---|---|---|---|---|---|
| table-quota | energy_commerce_retail_media.genomics_bronze | SecurableType.SCHEMA | 85 | 100 | 85.0 |
| table-quota | 1a00c03f-d59a-4486-bdcc-33a6b812f863 | SecurableType.METASTORE | 374 | 500 | 74.8 |
| schema-quota | system | SecurableType.CATALOG | 28 | 50 | 56.0 |
| schema-quota | energy_commerce_retail_media | SecurableType.CATALOG | 27 | 50 | 54.0 |
| table-quota | energy_commerce_retail_media.bronze | SecurableType.SCHEMA | 38 | 100 | 38.0 |
| table-quota | energy_commerce_retail_media.genomics_gold | SecurableType.SCHEMA | 29 | 100 | 29.0 |
| table-quota | energy_commerce_retail_media.genomics_silver | SecurableType.SCHEMA | 28 | 100 | 28.0 |
| table-quota | energy_commerce_retail_media.commerce_ml_models | SecurableType.SCHEMA | 27 | 100 | 27.0 |
| table-quota | energy_commerce_retail_media.energy_ml_models | SecurableType.SCHEMA | 27 | 100 | 27.0 |
| table-quota | energy_commerce_retail_media.energy_gold | SecurableType.SCHEMA | 22 | 100 | 22.0 |
| table-quota | energy_commerce_retail_media.ml_models | SecurableType.SCHEMA | 22 | 100 | 22.0 |
| volume-quota | 1a00c03f-d59a-4486-bdcc-33a6b812f863 | SecurableType.METASTORE | 10 | 50 | 20.0 |
| table-quota | energy_commerce_retail_media.energy_silver | SecurableType.SCHEMA | 18 | 100 | 18.0 |
| table-quota | energy_commerce_retail_media.energy_analytics | SecurableType.SCHEMA | 17 | 100 | 17.0 |
| table-quota | energy_commerce_retail_media.energy_ml_datasets | SecurableType.SCHEMA | 16 | 100 | 16.0 |
| table-quota | energy_commerce_retail_media.energy_silver_reference | SecurableType.SCHEMA | 12 | 100 | 12.0 |
| table-quota | energy_commerce_retail_media.genomics_ml_datasets | SecurableType.SCHEMA | 12 | 100 | 12.0 |
| table-quota | energy_commerce_retail_media.genomics_silver_reference | SecurableType.SCHEMA | 12 | 100 | 12.0 |
| table-quota | energy_commerce_retail_media.shared_conformed | SecurableType.SCHEMA | 11 | 100 | 11.0 |
| abac-policy-quota | system | SecurableType.CATALOG | 5 | 50 | 10.0 |
| abac-policy-quota | 1a00c03f-d59a-4486-bdcc-33a6b812f863 | SecurableType.METASTORE | 5 | 50 | 10.0 |
| table-quota | energy_commerce_retail_media.knowledge | SecurableType.SCHEMA | 8 | 100 | 8.0 |
| table-quota | energy_commerce_retail_media.commerce_ml_datasets | SecurableType.SCHEMA | 8 | 100 | 8.0 |
| table-quota | system.lakeflow_by_principal | SecurableType.SCHEMA | 7 | 100 | 7.0 |
| table-quota | energy_commerce_retail_media.ml_datasets_shared | SecurableType.SCHEMA | 7 | 100 | 7.0 |
| table-quota | energy_commerce_retail_media.genomics_analytics | SecurableType.SCHEMA | 6 | 100 | 6.0 |
| table-quota | energy_commerce_retail_media.commerce_silver | SecurableType.SCHEMA | 6 | 100 | 6.0 |
| table-quota | system.compute_by_principal | SecurableType.SCHEMA | 6 | 100 | 6.0 |
| table-quota | energy_commerce_retail_media.commerce_gold | SecurableType.SCHEMA | 5 | 100 | 5.0 |
| privilege-quota | 1a00c03f-d59a-4486-bdcc-33a6b812f863 | SecurableType.METASTORE | 9 | 200 | 4.5 |
| schema-quota | learn_get_started_de_sharique020709 | SecurableType.CATALOG | 2 | 50 | 4.0 |
| catalog-quota | 1a00c03f-d59a-4486-bdcc-33a6b812f863 | SecurableType.METASTORE | 2 | 50 | 4.0 |
| volume-quota | energy_commerce_retail_media.knowledge | SecurableType.SCHEMA | 2 | 50 | 4.0 |
| table-quota | energy_commerce_retail_media.commerce_analytics | SecurableType.SCHEMA | 4 | 100 | 4.0 |
| volume-quota | energy_commerce_retail_media.bronze | SecurableType.SCHEMA | 2 | 50 | 4.0 |
| table-quota | energy_commerce_retail_media.quality | SecurableType.SCHEMA | 4 | 100 | 4.0 |
| volume-quota | energy_commerce_retail_media.energy_ml_models | SecurableType.SCHEMA | 2 | 50 | 4.0 |
| privilege-quota | energy_commerce_retail_media | SecurableType.CATALOG | 7 | 200 | 3.5 |
| table-quota | system.mlflow_by_principal | SecurableType.SCHEMA | 3 | 100 | 3.0 |
| table-quota | system.ai_gateway_by_principal | SecurableType.SCHEMA | 3 | 100 | 3.0 |
| table-quota | system.storage_by_principal | SecurableType.SCHEMA | 3 | 100 | 3.0 |
| privilege-quota | energy_commerce_retail_media.quality.quality_audit_log | SecurableType.TABLE | 3 | 100 | 3.0 |
| privilege-quota | samples | SecurableType.CATALOG | 5 | 200 | 2.5 |
| privilege-quota | energy_commerce_retail_media.quality | SecurableType.SCHEMA | 5 | 200 | 2.5 |
| provider-quota | 1a00c03f-d59a-4486-bdcc-33a6b812f863 | SecurableType.METASTORE | 1 | 50 | 2.0 |
| table-quota | system.billing_by_principal | SecurableType.SCHEMA | 2 | 100 | 2.0 |
| volume-quota | samples.sec | SecurableType.SCHEMA | 1 | 50 | 2.0 |
| privilege-quota | system.ai | SecurableType.SCHEMA | 4 | 200 | 2.0 |
| table-quota | system.alert_by_principal | SecurableType.SCHEMA | 2 | 100 | 2.0 |
| table-quota | system.access_by_principal | SecurableType.SCHEMA | 2 | 100 | 2.0 |
| volume-quota | learn_get_started_de_sharique020709.get_started_de | SecurableType.SCHEMA | 1 | 50 | 2.0 |
| privilege-quota | energy_commerce_retail_media.energy_analytics | SecurableType.SCHEMA | 4 | 200 | 2.0 |
| privilege-quota | system.__internal_ai | SecurableType.SCHEMA | 4 | 200 | 2.0 |
| volume-quota | system.__internal_ai | SecurableType.SCHEMA | 1 | 50 | 2.0 |
| volume-quota | samples.databricks | SecurableType.SCHEMA | 1 | 50 | 2.0 |
| privilege-quota | energy_commerce_retail_media.shared_conformed | SecurableType.SCHEMA | 3 | 200 | 1.5 |
| privilege-quota | system | SecurableType.CATALOG | 2 | 200 | 1.0 |
| privilege-quota | system.billing_by_principal | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | system.lakeflow | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | system.mlflow_by_principal | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | energy_commerce_retail_media.genomics_analytics | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | system.sharing | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | system.lakeflow_pipeline_events_preview | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | energy_commerce_retail_media.energy_semantic | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| table-quota | energy_commerce_retail_media.energy_semantic | SecurableType.SCHEMA | 1 | 100 | 1.0 |
| table-quota | system.__internal_data_quality_monitoring | SecurableType.SCHEMA | 1 | 100 | 1.0 |
| privilege-quota | system.access | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| table-quota | energy_commerce_retail_media.commerce_silver_reference | SecurableType.SCHEMA | 1 | 100 | 1.0 |
| privilege-quota | system.tags | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | energy_commerce_retail_media.commerce_semantic | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| table-quota | energy_commerce_retail_media.commerce_semantic | SecurableType.SCHEMA | 1 | 100 | 1.0 |
| privilege-quota | system.query | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | system.storage | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | system.sharing_by_principal | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| table-quota | system.sharing_by_principal | SecurableType.SCHEMA | 1 | 100 | 1.0 |
| privilege-quota | system.alert_by_principal | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | system.billing | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | system.mlflow | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | system.ai_gateway_by_principal | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | system.connectors | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | system.compute_by_principal | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | system.access_by_principal | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | system.lakeflow_by_principal | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | energy_commerce_retail_media.commerce_analytics | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | system.storage_by_principal | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | system.compute | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | system.ai_gateway | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| table-quota | system.data_quality_monitoring | SecurableType.SCHEMA | 1 | 100 | 1.0 |
| privilege-quota | system.alert | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | system.skills | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | system.serving | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | energy_commerce_retail_media.ml_models | SecurableType.SCHEMA | 2 | 200 | 1.0 |
| privilege-quota | system.data_quality_monitoring | SecurableType.SCHEMA | 1 | 200 | 0.5 |
| tag-quota | system.lakeflow_by_principal.pipelines | SecurableType.TABLE | 2 | 1000 | 0.2 |
| tag-quota | system.query.history | SecurableType.TABLE | 1 | 1000 | 0.1 |
| schema-quota | samples | SecurableType.CATALOG | 0 | 50 | 0.0 |
| external_location-quota | 1a00c03f-d59a-4486-bdcc-33a6b812f863 | SecurableType.METASTORE | 0 | 50 | 0.0 |
| recipient-quota | 1a00c03f-d59a-4486-bdcc-33a6b812f863 | SecurableType.METASTORE | 0 | 50 | 0.0 |
| registered-model-quota | 1a00c03f-d59a-4486-bdcc-33a6b812f863 | SecurableType.METASTORE | 0 | 100 | 0.0 |
| share-quota | 1a00c03f-d59a-4486-bdcc-33a6b812f863 | SecurableType.METASTORE | 0 | 50 | 0.0 |
| storage_credential-quota | 1a00c03f-d59a-4486-bdcc-33a6b812f863 | SecurableType.METASTORE | 0 | 1000 | 0.0 |
| function-quota | energy_commerce_retail_media.energy_silver_reference | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.energy_silver_reference | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.billing_by_principal | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.billing_by_principal | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.lakeflow | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.lakeflow | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | system.lakeflow | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | samples.accuweather | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | samples.accuweather | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | samples.accuweather | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | samples.sec | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | samples.sec | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | samples.sec | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.mlflow_by_principal | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.mlflow_by_principal | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.genomics_analytics | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.genomics_analytics | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.energy_gold | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.energy_gold | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.sharing | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.sharing | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | system.sharing | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.commerce_ml_models | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.commerce_ml_models | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.lakeflow_pipeline_events_preview | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.lakeflow_pipeline_events_preview | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | system.lakeflow_pipeline_events_preview | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.__internal_functions | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.__internal_functions | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | system.__internal_functions | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.energy_semantic | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.energy_semantic | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | samples.bakehouse | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | samples.bakehouse | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | samples.bakehouse | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.__internal_data_quality_monitoring | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.__internal_data_quality_monitoring | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.commerce_silver | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.commerce_silver | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.access | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.access | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | system.access | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.commerce_silver_reference | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.commerce_silver_reference | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.tags | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.tags | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | system.tags | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | samples.tpcds_sf1000 | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | samples.tpcds_sf1000 | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | samples.tpcds_sf1000 | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.knowledge | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.knowledge | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.ai | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.ai | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | system.ai | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.default | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.default | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | energy_commerce_retail_media.default | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.commerce_semantic | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.commerce_semantic | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.query | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.query | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | system.query | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.storage | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.storage | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | system.storage | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.sharing_by_principal | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.sharing_by_principal | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.alert_by_principal | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.alert_by_principal | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | samples.tpch_sf100 | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | samples.tpch_sf100 | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | samples.tpch_sf100 | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.billing | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.billing | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | system.billing | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | learn_get_started_de_sharique020709.default | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | learn_get_started_de_sharique020709.default | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | learn_get_started_de_sharique020709.default | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.genomics_ml_datasets | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.genomics_ml_datasets | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.shared_conformed | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.shared_conformed | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.commerce_ml_datasets | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.commerce_ml_datasets | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.mlflow | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.mlflow | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | system.mlflow | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.ai_gateway_by_principal | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.ai_gateway_by_principal | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.connectors | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.connectors | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | system.connectors | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.compute_by_principal | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.compute_by_principal | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | samples.tpch_sf10 | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | samples.tpch_sf10 | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | samples.tpch_sf10 | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.genomics_gold | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.genomics_gold | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.access_by_principal | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.access_by_principal | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | samples.tpch_sf1000 | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | samples.tpch_sf1000 | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | samples.tpch_sf1000 | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.commerce_gold | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.commerce_gold | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | learn_get_started_de_sharique020709.get_started_de | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | learn_get_started_de_sharique020709.get_started_de | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | learn_get_started_de_sharique020709.get_started_de | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.lakeflow_by_principal | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.lakeflow_by_principal | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.commerce_analytics | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.commerce_analytics | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | samples.wanderbricks | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | samples.wanderbricks | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | samples.wanderbricks | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | samples.healthverity | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | samples.healthverity | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | samples.healthverity | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.energy_ml_datasets | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.energy_ml_datasets | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.storage_by_principal | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.storage_by_principal | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.genomics_bronze | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.genomics_bronze | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| volume-quota | energy_commerce_retail_media.genomics_bronze | SecurableType.SCHEMA | 0 | 50 | 0.0 |
| function-quota | energy_commerce_retail_media.energy_silver | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.energy_silver | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.ml_datasets_shared | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.ml_datasets_shared | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.energy_analytics | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.energy_analytics | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.compute | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.compute | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | system.compute | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | samples.tpch | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | samples.tpch | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | samples.tpch | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.__internal_ai | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.__internal_ai | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | system.__internal_ai | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.bronze | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.bronze | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.ai_gateway | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.ai_gateway | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | system.ai_gateway | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.genomics_silver_reference | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.genomics_silver_reference | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | samples.tpcds_sf1 | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | samples.tpcds_sf1 | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | samples.tpcds_sf1 | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.data_quality_monitoring | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.data_quality_monitoring | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.genomics_silver | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.genomics_silver | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.alert | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.alert | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | system.alert | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.skills | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.skills | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | system.skills | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | system.serving | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | system.serving | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | system.serving | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.ml_models | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.ml_models | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | samples.nyctaxi | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | samples.nyctaxi | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | samples.nyctaxi | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | samples.tpch_sf1 | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | samples.tpch_sf1 | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | samples.tpch_sf1 | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | samples.databricks | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | samples.databricks | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| table-quota | samples.databricks | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.quality | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.quality | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| function-quota | energy_commerce_retail_media.energy_ml_models | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| registered-model-quota | energy_commerce_retail_media.energy_ml_models | SecurableType.SCHEMA | 0 | 100 | 0.0 |
| tag-quota | system.mlflow_by_principal.experiments_latest | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.compute_by_principal.warehouse_events | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.compute_by_principal.instance_events | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.lakeflow_by_principal.job_task_run_timeline | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.alert_by_principal.alert_evaluation_history | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.compute_by_principal.instance_pools | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.access.audit | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.storage_by_principal.table_metrics_history | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.mlflow_by_principal.runs_latest | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.storage_by_principal.predictive_optimization_operations_history | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.storage_by_principal.auto_upgrade_operations_history | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.billing_by_principal.usage | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.lakeflow_by_principal.jobs | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.alert_by_principal.alerts | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.compute_by_principal.node_timeline | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.lakeflow_by_principal.pipeline_events | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.mlflow_by_principal.run_metrics_history | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.ai_gateway_by_principal.usage | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.sharing_by_principal.materialization_history | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.lakeflow_by_principal.job_tasks | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.compute_by_principal.clusters | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.access_by_principal.workspaces_latest | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.billing_by_principal.attributed_cost | SecurableType.TABLE | 0 | 1000 | 0.0 |
| privilege-quota | energy_commerce_retail_media.shared_conformed.metric_definition | SecurableType.TABLE | 0 | 100 | 0.0 |
| tag-quota | system.compute_by_principal.warehouses | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.ai_gateway_by_principal.cost | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.lakeflow_by_principal.pipeline_update_timeline | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.access_by_principal.clean_room_events | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.ai_gateway_by_principal.external_model_spend | SecurableType.TABLE | 0 | 1000 | 0.0 |
| tag-quota | system.lakeflow_by_principal.job_run_timeline | SecurableType.TABLE | 0 | 1000 | 0.0 |
| privilege-quota | system.data_quality_monitoring.table_results | SecurableType.TABLE | 0 | 100 | 0.0 |

## Per schema

| schema | tables | views | rows | files | size_bytes | size_mb | size_gb |
|---|---|---|---|---|---|---|---|
| bronze | 0 | 0 | 0 | 0 | 0 | 0.0 | 0.0 |
| commerce_analytics | 4 | 0 | 11396 | 4 | 207643 | 0.2 | 0.0 |
| commerce_gold | 5 | 0 | 137977134 | 166 | 24982348718 | 23825.02 | 23.267 |
| commerce_ml_datasets | 8 | 0 | 104503209 | 125 | 8629976100 | 8230.19 | 8.037 |
| commerce_ml_models | 0 | 0 | 0 | 0 | 0 | 0.0 | 0.0 |
| commerce_semantic | 1 | 0 | 3 | 1 | 4260 | 0.0 | 0.0 |
| commerce_silver | 6 | 0 | 143426792 | 288 | 16446073727 | 15684.2 | 15.317 |
| commerce_silver_reference | 0 | 0 | 0 | 0 | 0 | 0.0 | 0.0 |
| default | 0 | 0 | 0 | 0 | 0 | 0.0 | 0.0 |
| energy_analytics | 17 | 0 | 60568050 | 41 | 1050091789 | 1001.45 | 0.978 |
| energy_gold | 22 | 0 | 215628104 | 120 | 10192859126 | 9720.67 | 9.493 |
| energy_ml_datasets | 16 | 0 | 15122860 | 39 | 263586207 | 251.38 | 0.245 |
| energy_ml_models | 0 | 0 | 0 | 0 | 0 | 0.0 | 0.0 |
| energy_semantic | 1 | 0 | 5 | 1 | 4468 | 0.0 | 0.0 |
| energy_silver | 18 | 0 | 110063121 | 169 | 8347945037 | 7961.22 | 7.775 |
| energy_silver_reference | 12 | 0 | 24115106 | 47 | 827670247 | 789.33 | 0.771 |
| genomics_analytics | 6 | 0 | 3916305 | 6 | 50500021 | 48.16 | 0.047 |
| genomics_bronze | 0 | 0 | 0 | 0 | 0 | 0.0 | 0.0 |
| genomics_gold | 29 | 0 | 730748126 | 689 | 55646677911 | 53068.81 | 51.825 |
| genomics_ml_datasets | 12 | 0 | 33150396 | 38 | 2568081585 | 2449.11 | 2.392 |
| genomics_silver | 28 | 0 | 640399549 | 481 | 28545020776 | 27222.65 | 26.585 |
| genomics_silver_reference | 12 | 0 | 754102536 | 570 | 32760544350 | 31242.89 | 30.511 |
| knowledge | 8 | 0 | 27448615 | 124 | 6408880073 | 6111.98 | 5.969 |
| ml_datasets_shared | 7 | 0 | 254522478 | 316 | 7064558406 | 6737.29 | 6.579 |
| ml_models | 22 | 0 | 6477065 | 166 | 111604791 | 106.43 | 0.104 |
| quality | 4 | 0 | 1911751 | 32 | 39354440 | 37.53 | 0.037 |
| shared_conformed | 11 | 0 | 5888866 | 14 | 230243736 | 219.58 | 0.214 |

## Per table

| schema | table | type | rows | files | size_bytes | size_mb | last_modified | error |
|---|---|---|---|---|---|---|---|---|
| commerce_analytics | customer_journey_daily | MANAGED | 155 | 1 | 14264 | 0.01 | 2026-11-29 15:15:54 |  |
| commerce_analytics | ga4_demand_daily | MANAGED | 7408 | 1 | 39112 | 0.04 | 2026-11-29 15:12:13 |  |
| commerce_analytics | product_demand_daily | MANAGED | 3728 | 1 | 146857 | 0.14 | 2026-11-29 15:20:24 |  |
| commerce_analytics | retail_energy_monthly | MANAGED | 105 | 1 | 7410 | 0.01 | 2026-11-29 15:20:45 |  |
| commerce_gold | commerce_event | MANAGED | 110599465 | 103 | 21181620021 | 20200.37 | 2026-12-06 15:12:56 |  |
| commerce_gold | commerce_event_item | MANAGED | 3982732 | 4 | 208379690 | 198.73 | 2026-12-07 16:06:39 |  |
| commerce_gold | commerce_product | MANAGED | 208268 | 1 | 22496243 | 21.45 | 2026-12-20 13:18:39 |  |
| commerce_gold | commerce_session | MANAGED | 23186564 | 57 | 3569842776 | 3404.47 | 2026-12-20 13:17:05 |  |
| commerce_gold | retail_trade_index | MANAGED | 105 | 1 | 9988 | 0.01 | 2026-11-29 15:05:06 |  |
| commerce_ml_datasets | dataset_demand_monthly | MANAGED | 102 | 1 | 10781 | 0.01 | 2026-12-02 20:07:38 |  |
| commerce_ml_datasets | dataset_lapse | MANAGED | 3055882 | 2 | 60672609 | 57.86 | 2026-12-18 15:43:33 |  |
| commerce_ml_datasets | dataset_next_item_sequence | MANAGED | 87340475 | 107 | 7893865406 | 7528.18 | 2026-12-18 15:42:25 |  |
| commerce_ml_datasets | dataset_session_purchase | MANAGED | 7646866 | 9 | 618847651 | 590.18 | 2026-12-18 15:44:13 |  |
| commerce_ml_datasets | features_product_asof_ga4 | MANAGED | 51188 | 1 | 196965 | 0.19 | 2026-12-02 18:12:05 |  |
| commerce_ml_datasets | features_product_asof_rees46 | MANAGED | 5001492 | 2 | 12682941 | 12.1 | 2026-12-02 20:07:02 |  |
| commerce_ml_datasets | target_basket_ga4 | MANAGED | 4446 | 1 | 144341 | 0.14 | 2026-12-02 18:28:22 |  |
| commerce_ml_datasets | target_basket_rees46 | MANAGED | 1402758 | 2 | 43555406 | 41.54 | 2026-12-09 15:22:37 |  |
| commerce_semantic | metric_definition | MANAGED | 3 | 1 | 4260 | 0.0 | 2026-11-30 17:32:54 |  |
| commerce_silver | commerce_event | MANAGED | 110599465 | 207 | 12541392714 | 11960.4 | 2026-12-18 17:09:12 |  |
| commerce_silver | commerce_product | MANAGED | 208268 | 17 | 23321232 | 22.24 | 2026-12-01 22:28:20 |  |
| commerce_silver | commerce_session | MANAGED | 23186564 | 52 | 3204556082 | 3056.1 | 2026-12-06 15:12:29 |  |
| commerce_silver | commerce_user | MANAGED | 5449658 | 9 | 505768947 | 482.34 | 2026-12-20 13:16:13 |  |
| commerce_silver | ga4_event_item | MANAGED | 3982732 | 2 | 171026445 | 163.1 | 2026-12-18 17:08:58 |  |
| commerce_silver | retail_trade_index | MANAGED | 105 | 1 | 8307 | 0.01 | 2026-11-24 22:11:50 |  |
| energy_analytics | capacity_margin_yearly | MANAGED | 12 | 1 | 3848 | 0.0 | 2026-11-29 15:28:17 |  |
| energy_analytics | capacity_registry | MANAGED | 8971821 | 6 | 106816254 | 101.87 | 2026-12-20 13:16:22 |  |
| energy_analytics | capacity_utilisation_monthly | MANAGED | 3369 | 1 | 51996 | 0.05 | 2026-11-29 15:28:00 |  |
| energy_analytics | cross_border_trade | MANAGED | 1066971 | 1 | 13186940 | 12.58 | 2026-12-20 13:19:18 |  |
| energy_analytics | extreme_weather_stress_event | MANAGED | 97194 | 4 | 503367 | 0.48 | 2026-11-29 15:35:04 |  |
| energy_analytics | fleet_lifecycle_event | MANAGED | 10252521 | 10 | 490231103 | 467.52 | 2026-12-07 16:07:20 |  |
| energy_analytics | forecast_accuracy | MANAGED | 19000 | 1 | 422129 | 0.4 | 2026-11-29 15:25:47 |  |
| energy_analytics | generation_by_carrier_daily | MANAGED | 89706 | 1 | 591468 | 0.56 | 2026-11-29 15:25:18 |  |
| energy_analytics | grid_intervention_daily | MANAGED | 11666 | 1 | 104817 | 0.1 | 2026-11-29 15:25:44 |  |
| energy_analytics | market_price_daily | MANAGED | 14582 | 1 | 676008 | 0.64 | 2026-11-29 15:25:31 |  |
| energy_analytics | market_timeseries | MANAGED | 335197 | 1 | 5358116 | 5.11 | 2026-11-29 15:25:24 |  |
| energy_analytics | negative_price_event | MANAGED | 2116 | 1 | 48275 | 0.05 | 2026-11-29 15:25:35 |  |
| energy_analytics | operator_concentration | MANAGED | 39546987 | 8 | 429806547 | 409.9 | 2026-12-07 16:06:57 |  |
| energy_analytics | regional_fleet_monthly | MANAGED | 51357 | 1 | 481498 | 0.46 | 2026-11-29 15:28:12 |  |
| energy_analytics | site_energy_weather_daily | MANAGED | 50952 | 1 | 577508 | 0.55 | 2026-11-29 15:29:01 |  |
| energy_analytics | support_scheme_buildout | MANAGED | 5695 | 1 | 49918 | 0.05 | 2026-11-29 15:28:56 |  |
| energy_analytics | weather_energy_daily | MANAGED | 48904 | 1 | 1181997 | 1.13 | 2026-11-29 15:29:13 |  |
| energy_gold | balancing_area | MANAGED | 1118 | 1 | 60454 | 0.06 | 2026-11-29 15:04:37 |  |
| energy_gold | capacity_plan | MANAGED | 52 | 1 | 6559 | 0.01 | 2026-11-29 15:07:32 |  |
| energy_gold | channel_reading | MANAGED | 63243582 | 5 | 547895280 | 522.51 | 2026-12-20 13:18:07 |  |
| energy_gold | energy_component | MANAGED | 16616582 | 10 | 1117706589 | 1065.93 | 2026-12-12 14:19:33 |  |
| energy_gold | entity_link | MANAGED | 73354195 | 21 | 2868692008 | 2735.8 | 2026-12-20 13:20:19 |  |
| energy_gold | forecast_actual | MANAGED | 156746 | 1 | 18951180 | 18.07 | 2026-12-20 13:16:29 |  |
| energy_gold | generation_unit | MANAGED | 9407161 | 26 | 1208428343 | 1152.45 | 2026-12-07 16:06:48 |  |
| energy_gold | grid_connection_point | MANAGED | 5867232 | 7 | 357104084 | 340.56 | 2026-12-07 16:07:13 |  |
| energy_gold | grid_intervention_event | MANAGED | 39550 | 1 | 3938602 | 3.76 | 2026-11-29 15:21:45 |  |
| energy_gold | grid_location | MANAGED | 6776394 | 2 | 249974038 | 238.39 | 2026-12-06 15:11:33 |  |
| energy_gold | grid_network | MANAGED | 1740 | 1 | 69840 | 0.07 | 2026-11-29 15:04:29 |  |
| energy_gold | iot_device | MANAGED | 198164 | 1 | 18116428 | 17.28 | 2026-12-20 13:19:23 |  |
| energy_gold | market_actor | MANAGED | 5616357 | 2 | 144616088 | 137.92 | 2026-12-06 15:11:27 |  |
| energy_gold | market_actor_role | MANAGED | 15689 | 1 | 1530710 | 1.46 | 2026-11-29 15:07:43 |  |
| energy_gold | market_price | MANAGED | 335197 | 1 | 25021048 | 23.86 | 2026-12-20 13:17:56 |  |
| energy_gold | market_zone_price_daily | MANAGED | 57462 | 1 | 4111685 | 3.92 | 2026-11-29 15:21:32 |  |
| energy_gold | plant_sensor_observation | MANAGED | 9568 | 1 | 740947 | 0.71 | 2026-11-29 15:21:41 |  |
| energy_gold | power_plant | MANAGED | 2613 | 1 | 474731 | 0.45 | 2026-11-29 15:07:16 |  |
| energy_gold | storage_plant | MANAGED | 2774446 | 1 | 73028772 | 69.65 | 2026-12-06 15:11:48 |  |
| energy_gold | unit_event | MANAGED | 795418 | 3 | 38557112 | 36.77 | 2026-12-20 13:17:12 |  |
| energy_gold | weather_daily | MANAGED | 2969510 | 4 | 215140729 | 205.17 | 2026-12-20 13:19:02 |  |
| energy_gold | weather_observation | MANAGED | 27389328 | 28 | 3298693899 | 3145.88 | 2026-12-20 13:17:26 |  |
| energy_ml_datasets | dataset_buildout | MANAGED | 3200 | 1 | 85029 | 0.08 | 2026-12-02 20:06:08 |  |
| energy_ml_datasets | dataset_cross_border | MANAGED | 38077 | 1 | 1961692 | 1.87 | 2026-12-02 20:06:16 |  |
| energy_ml_datasets | dataset_honda | MANAGED | 867297 | 2 | 49034110 | 46.76 | 2026-12-18 15:43:39 |  |
| energy_ml_datasets | dataset_market_daily | MANAGED | 43044 | 5 | 6069703 | 5.79 | 2026-12-18 15:42:51 |  |
| energy_ml_datasets | dataset_market_quarter_hour | MANAGED | 69216 | 1 | 8229353 | 7.85 | 2026-12-18 15:43:25 |  |
| energy_ml_datasets | dataset_redispatch | MANAGED | 50622 | 2 | 2855307 | 2.72 | 2026-12-18 15:42:35 |  |
| energy_ml_datasets | dataset_self_supervised_rl | MANAGED | 2225773 | 3 | 36192156 | 34.52 | 2026-12-18 15:43:45 |  |
| energy_ml_datasets | dataset_unit | MANAGED | 10471454 | 7 | 146420197 | 139.64 | 2026-12-18 15:44:04 |  |
| energy_ml_datasets | features_calendar_market_area | MANAGED | 32868 | 1 | 117612 | 0.11 | 2026-12-02 18:11:53 |  |
| energy_ml_datasets | features_cell_day_wind | MANAGED | 409170 | 1 | 4999899 | 4.77 | 2026-12-02 18:57:06 |  |
| energy_ml_datasets | features_hub_height_fill | MANAGED | 35266 | 8 | 295318 | 0.28 | 2026-12-02 18:44:11 |  |
| energy_ml_datasets | features_pv_forecast_daily | MANAGED | 2965 | 1 | 44822 | 0.04 | 2026-12-02 18:13:00 |  |
| energy_ml_datasets | features_station_day_radiation | MANAGED | 44911 | 1 | 217087 | 0.21 | 2026-12-02 18:57:40 |  |
| energy_ml_datasets | features_station_day_wind | MANAGED | 82276 | 1 | 577575 | 0.55 | 2026-11-26 11:48:30 |  |
| energy_ml_datasets | target_honda_increment | MANAGED | 723470 | 3 | 6340802 | 6.05 | 2026-12-02 18:44:44 |  |
| energy_ml_datasets | target_load | MANAGED | 23251 | 1 | 145545 | 0.14 | 2026-12-02 18:13:41 |  |
| energy_semantic | metric_definition | MANAGED | 5 | 1 | 4468 | 0.0 | 2026-11-30 17:33:01 |  |
| energy_silver | device_telemetry_snapshot | MANAGED | 198164 | 1 | 18116162 | 17.28 | 2026-12-20 13:16:51 |  |
| energy_silver | energy_component | MANAGED | 16616582 | 12 | 1119023445 | 1067.18 | 2026-12-18 18:36:04 |  |
| energy_silver | energy_observation | MANAGED | 3753157 | 8 | 510034307 | 486.41 | 2026-12-18 18:36:51 |  |
| energy_silver | generation_unit | MANAGED | 9407161 | 10 | 878795819 | 838.09 | 2026-12-02 20:06:40 |  |
| energy_silver | grid_intervention_event | MANAGED | 39550 | 1 | 3938314 | 3.76 | 2026-11-25 00:08:10 |  |
| energy_silver | market_zone_price_daily | MANAGED | 57462 | 1 | 4111372 | 3.92 | 2026-11-27 16:34:46 |  |
| energy_silver | plant_operating_sample | MANAGED | 9568 | 1 | 740683 | 0.71 | 2026-11-25 00:07:28 |  |
| energy_silver | power_plant_capacity_plan | MANAGED | 13 | 1 | 6453 | 0.01 | 2026-11-25 00:07:02 |  |
| energy_silver | power_plant_register | MANAGED | 2613 | 1 | 213138 | 0.2 | 2026-11-25 00:06:39 |  |
| energy_silver | register_change_event | MANAGED | 756015 | 3 | 36615778 | 34.92 | 2026-12-19 23:26:43 |  |
| energy_silver | register_link | MANAGED | 27311082 | 25 | 1292214146 | 1232.35 | 2026-12-18 18:35:58 |  |
| energy_silver | storage_plant | MANAGED | 2774446 | 2 | 73032251 | 69.65 | 2026-12-02 00:01:20 |  |
| energy_silver | support_registration | MANAGED | 9337447 | 11 | 618202078 | 589.56 | 2026-12-02 21:29:06 |  |
| energy_silver | unit_authorisation | MANAGED | 37722 | 1 | 1833897 | 1.75 | 2026-11-24 23:40:44 |  |
| energy_silver | unit_repowering | MANAGED | 1681 | 1 | 35976 | 0.03 | 2026-11-24 23:40:52 |  |
| energy_silver | unit_weather_station_link | MANAGED | 9401620 | 6 | 388264342 | 370.28 | 2026-11-25 12:56:17 |  |
| energy_silver | weather_daily | MANAGED | 2969510 | 6 | 215282482 | 205.31 | 2026-12-18 18:35:44 |  |
| energy_silver | weather_observation | MANAGED | 27389328 | 78 | 3187484394 | 3039.82 | 2026-12-18 14:16:30 |  |
| energy_silver_reference | balancing_area | MANAGED | 1118 | 1 | 60192 | 0.06 | 2026-11-24 23:43:16 |  |
| energy_silver_reference | energy_carrier_map | MANAGED | 105 | 8 | 36428 | 0.03 | 2026-11-25 12:54:43 |  |
| energy_silver_reference | grid_connection_point | MANAGED | 5867232 | 4 | 202269525 | 192.9 | 2026-12-18 18:36:10 |  |
| energy_silver_reference | grid_location | MANAGED | 6776394 | 4 | 249926632 | 238.35 | 2026-12-18 18:35:37 |  |
| energy_silver_reference | grid_network | MANAGED | 1740 | 1 | 69590 | 0.07 | 2026-11-24 23:41:56 |  |
| energy_silver_reference | market_actor | MANAGED | 5616357 | 6 | 144601436 | 137.9 | 2026-12-18 18:36:22 |  |
| energy_silver_reference | market_actor_role | MANAGED | 15689 | 1 | 435996 | 0.42 | 2026-11-24 23:41:31 |  |
| energy_silver_reference | reference_code_list | MANAGED | 1967 | 9 | 130893 | 0.12 | 2026-11-27 16:00:07 |  |
| energy_silver_reference | weather_location | MANAGED | 218 | 5 | 47130 | 0.04 | 2026-11-27 15:59:29 |  |
| energy_silver_reference | weather_missing_value_period | MANAGED | 5823062 | 3 | 229601966 | 218.97 | 2026-12-18 17:08:51 |  |
| energy_silver_reference | weather_missingness_reconciliation | MANAGED | 1391 | 1 | 62071 | 0.06 | 2026-11-27 16:02:13 |  |
| energy_silver_reference | weather_station_period | MANAGED | 9833 | 4 | 428388 | 0.41 | 2026-11-27 15:59:55 |  |
| genomics_analytics | classification_change_summary | MANAGED | 193 | 1 | 5226 | 0.0 | 2026-11-29 15:48:13 |  |
| genomics_analytics | disease_overview | MANAGED | 266194 | 1 | 14498491 | 13.83 | 2026-12-20 13:20:42 |  |
| genomics_analytics | gene_prioritization | MANAGED | 228120 | 1 | 2153398 | 2.05 | 2026-11-29 15:47:39 |  |
| genomics_analytics | genetic_test_panel | MANAGED | 305239 | 1 | 1455105 | 1.39 | 2026-11-29 15:47:49 |  |
| genomics_analytics | population_risk | MANAGED | 533351 | 1 | 1320202 | 1.26 | 2026-11-29 15:48:10 |  |
| genomics_analytics | variant_review_queue | MANAGED | 2583208 | 1 | 31067599 | 29.63 | 2026-12-20 13:18:21 |  |
| genomics_gold | article_lead_component | MANAGED | 14421 | 8 | 1101146 | 1.05 | 2026-12-10 19:43:29 |  |
| genomics_gold | benchmark_variant | MANAGED | 14697654 | 13 | 703295664 | 670.72 | 2026-12-06 16:39:51 |  |
| genomics_gold | case_assay_record | MANAGED | 62508508 | 66 | 4979804380 | 4749.11 | 2026-12-06 16:38:53 |  |
| genomics_gold | cell_line_profile | MANAGED | 3450 | 1 | 317489 | 0.3 | 2026-11-29 15:25:06 |  |
| genomics_gold | clinical_trial_profile | MANAGED | 612543 | 4 | 349831642 | 333.63 | 2026-12-20 13:17:51 |  |
| genomics_gold | clinvar_classification_change | MANAGED | 519421 | 4 | 3922569 | 3.74 | 2026-11-29 15:29:07 |  |
| genomics_gold | disease_profile | MANAGED | 266194 | 1 | 14140409 | 13.49 | 2026-12-20 13:19:07 |  |
| genomics_gold | dms_assay | MANAGED | 2621 | 1 | 1231536 | 1.17 | 2026-11-29 15:46:43 |  |
| genomics_gold | dms_assay_mutant | MANAGED | 548557 | 1 | 26184326 | 24.97 | 2026-12-02 11:20:07 |  |
| genomics_gold | drug_profile | MANAGED | 2903856 | 11 | 363234311 | 346.41 | 2026-12-20 13:18:33 |  |
| genomics_gold | embedding_split | MANAGED | 2 | 1 | 27866 | 0.03 | 2026-11-29 15:46:50 |  |
| genomics_gold | entity_article_link | MANAGED | 20395 | 1 | 3501687 | 3.34 | 2026-12-08 11:33:57 |  |
| genomics_gold | entity_identity_record | MANAGED | 136479072 | 54 | 10806753473 | 10306.12 | 2026-12-06 16:40:01 |  |
| genomics_gold | epitope_profile | MANAGED | 2910311 | 6 | 108426389 | 103.4 | 2026-12-20 13:19:13 |  |
| genomics_gold | gene_disease_profile | MANAGED | 18490272 | 5 | 1006096926 | 959.49 | 2026-12-20 02:29:35 |  |
| genomics_gold | gene_measurement | MANAGED | 261402088 | 311 | 21921410883 | 20905.89 | 2026-12-06 16:40:23 |  |
| genomics_gold | gene_profile | MANAGED | 228120 | 2 | 24881507 | 23.73 | 2026-12-04 17:51:47 |  |
| genomics_gold | genetic_test_profile | MANAGED | 512638 | 1 | 19831830 | 18.91 | 2026-12-02 11:20:15 |  |
| genomics_gold | multi_value_attribute | MANAGED | 52 | 9 | 51114 | 0.05 | 2026-11-29 15:07:24 |  |
| genomics_gold | multi_value_score | MANAGED | 60138 | 1 | 2294777 | 2.19 | 2026-11-29 15:50:28 |  |
| genomics_gold | protein_profile | MANAGED | 461199 | 1 | 24398403 | 23.27 | 2026-12-02 11:20:24 |  |
| genomics_gold | protein_variant_record | MANAGED | 147027804 | 111 | 10987912243 | 10478.89 | 2026-12-06 16:40:36 |  |
| genomics_gold | relation_record | MANAGED | 43525722 | 31 | 2140389504 | 2041.23 | 2026-12-11 15:02:19 |  |
| genomics_gold | somatic_mutation_profile | MANAGED | 3600920 | 5 | 272930435 | 260.29 | 2026-12-20 13:16:37 |  |
| genomics_gold | somatic_site_profile | MANAGED | 3091452 | 4 | 33628059 | 32.07 | 2026-12-20 13:17:32 |  |
| genomics_gold | structural_variant_profile | MANAGED | 7974145 | 2 | 126590648 | 120.73 | 2026-12-07 16:07:05 |  |
| genomics_gold | transcript_profile | MANAGED | 663754 | 2 | 33227214 | 31.69 | 2026-12-06 15:12:49 |  |
| genomics_gold | tumor_sample_profile | MANAGED | 10295 | 1 | 484915 | 0.46 | 2026-11-29 15:25:56 |  |
| genomics_gold | variant_profile | MANAGED | 22212522 | 31 | 1690776566 | 1612.45 | 2026-12-20 13:20:54 |  |
| genomics_ml_datasets | dataset_assay | MANAGED | 1531974 | 2 | 37979200 | 36.22 | 2026-12-02 20:08:20 |  |
| genomics_ml_datasets | dataset_association | MANAGED | 977989 | 2 | 34746961 | 33.14 | 2026-12-02 20:08:28 |  |
| genomics_ml_datasets | dataset_benchmark | MANAGED | 14697654 | 10 | 857927508 | 818.18 | 2026-12-18 15:42:44 |  |
| genomics_ml_datasets | dataset_dependency | MANAGED | 969681 | 1 | 90720408 | 86.52 | 2026-12-02 20:08:54 |  |
| genomics_ml_datasets | dataset_expression | MANAGED | 994327 | 1 | 106493777 | 101.56 | 2026-12-02 20:09:05 |  |
| genomics_ml_datasets | dataset_faers | MANAGED | 992182 | 1 | 12887137 | 12.29 | 2026-12-02 20:09:16 |  |
| genomics_ml_datasets | dataset_frequency | MANAGED | 980560 | 2 | 114176131 | 108.89 | 2026-12-02 20:09:22 |  |
| genomics_ml_datasets | dataset_gene | MANAGED | 266749 | 3 | 50293597 | 47.96 | 2026-12-18 15:43:51 |  |
| genomics_ml_datasets | dataset_reclassification | MANAGED | 965604 | 2 | 109698520 | 104.62 | 2026-12-02 20:09:41 |  |
| genomics_ml_datasets | dataset_trial | MANAGED | 298346 | 1 | 11317882 | 10.79 | 2026-12-02 20:09:48 |  |
| genomics_ml_datasets | dataset_tumor | MANAGED | 10288 | 1 | 581154 | 0.55 | 2026-12-02 20:09:54 |  |
| genomics_ml_datasets | dataset_variant | MANAGED | 10465042 | 12 | 1141259310 | 1088.39 | 2026-12-18 15:43:12 |  |
| genomics_silver | benchmark_variant | MANAGED | 14697654 | 17 | 701468741 | 668.97 | 2026-12-18 15:43:04 |  |
| genomics_silver | clinical_trial | MANAGED | 612543 | 8 | 354150751 | 337.74 | 2026-12-20 13:20:36 |  |
| genomics_silver | dms_assay | MANAGED | 2621 | 1 | 1231532 | 1.17 | 2026-11-24 23:26:22 |  |
| genomics_silver | dms_assay_mutant | MANAGED | 548557 | 1 | 24362437 | 23.23 | 2026-12-20 13:20:12 |  |
| genomics_silver | embedding_split | MANAGED | 2 | 1 | 27856 | 0.03 | 2026-11-24 23:26:06 |  |
| genomics_silver | entity_relation | MANAGED | 43525722 | 37 | 2104844119 | 2007.34 | 2026-12-18 15:43:19 |  |
| genomics_silver | epitope | MANAGED | 2910311 | 1 | 84988803 | 81.05 | 2026-12-02 01:17:18 |  |
| genomics_silver | epitope_mhc_assay | MANAGED | 5777975 | 2 | 121382228 | 115.76 | 2026-12-21 17:43:57 |  |
| genomics_silver | faers_case | MANAGED | 4056792 | 2 | 280809493 | 267.8 | 2026-12-20 13:17:18 |  |
| genomics_silver | faers_case_drug | MANAGED | 18864754 | 13 | 935554584 | 892.21 | 2026-12-18 18:36:41 |  |
| genomics_silver | faers_case_item | MANAGED | 33808987 | 15 | 1459656211 | 1392.04 | 2026-12-18 18:36:46 |  |
| genomics_silver | gene_dependency | MANAGED | 24274029 | 16 | 994049818 | 948.0 | 2026-12-20 13:18:01 |  |
| genomics_silver | gene_disease_score_year | MANAGED | 158172560 | 102 | 6220683347 | 5932.51 | 2026-12-21 17:43:48 |  |
| genomics_silver | gene_expression_median | MANAGED | 4014244 | 1 | 150248348 | 143.29 | 2026-12-18 18:36:36 |  |
| genomics_silver | locus_score | MANAGED | 20025911 | 14 | 792438616 | 755.73 | 2026-12-18 15:42:58 |  |
| genomics_silver | perturbation_expression | MANAGED | 10772362 | 10 | 619434516 | 590.74 | 2026-12-18 15:43:57 |  |
| genomics_silver | perturbation_sample | MANAGED | 1344 | 1 | 113052 | 0.11 | 2026-11-25 00:08:15 |  |
| genomics_silver | protein_residue_score | MANAGED | 15088388 | 8 | 532799475 | 508.12 | 2026-12-20 13:20:06 |  |
| genomics_silver | regulatory_element_gene_link | MANAGED | 64167549 | 64 | 3750145330 | 3576.42 | 2026-12-20 13:20:48 |  |
| genomics_silver | somatic_mutation | MANAGED | 3600920 | 6 | 257984796 | 246.03 | 2026-12-18 18:35:51 |  |
| genomics_silver | tumor_sample | MANAGED | 10295 | 1 | 238285 | 0.23 | 2026-11-25 00:06:27 |  |
| genomics_silver | variant | MANAGED | 22212522 | 9 | 631056557 | 601.82 | 2026-12-18 14:16:53 |  |
| genomics_silver | variant_classification | MANAGED | 14214237 | 14 | 633486896 | 604.14 | 2026-12-20 13:18:26 |  |
| genomics_silver | variant_condition | MANAGED | 29039994 | 33 | 1378681758 | 1314.81 | 2026-12-20 13:20:24 |  |
| genomics_silver | variant_feature_overlap | MANAGED | 79808463 | 55 | 3441944510 | 3282.49 | 2026-12-20 13:18:56 |  |
| genomics_silver | variant_hgvs | MANAGED | 7832977 | 9 | 459480253 | 438.19 | 2026-12-20 13:16:45 |  |
| genomics_silver | variant_population_frequency | MANAGED | 40154448 | 24 | 1745796227 | 1664.92 | 2026-12-18 18:36:16 |  |
| genomics_silver | variant_sequence_window | MANAGED | 22203388 | 16 | 867962237 | 827.75 | 2026-12-02 21:30:06 |  |
| genomics_silver_reference | amino_acid_substitution | MANAGED | 400 | 1 | 11067 | 0.01 | 2026-11-25 00:51:20 |  |
| genomics_silver_reference | cell_line | MANAGED | 3450 | 1 | 322655 | 0.31 | 2026-11-24 22:51:52 |  |
| genomics_silver_reference | entity_claim | MANAGED | 79081391 | 69 | 3735926586 | 3562.86 | 2026-12-20 13:17:39 |  |
| genomics_silver_reference | entity_coordinate | MANAGED | 4043423 | 2 | 175628500 | 167.49 | 2026-12-18 17:09:04 |  |
| genomics_silver_reference | entity_derived_attribute | MANAGED | 611540113 | 430 | 25925728459 | 24724.7 | 2026-12-18 18:36:29 |  |
| genomics_silver_reference | entity_id_crosswalk | MANAGED | 35792765 | 35 | 1564416275 | 1491.94 | 2026-12-18 14:16:46 |  |
| genomics_silver_reference | entity_master | MANAGED | 4523118 | 14 | 472317024 | 450.44 | 2026-12-18 14:16:59 |  |
| genomics_silver_reference | entity_name | MANAGED | 15446400 | 13 | 705275495 | 672.6 | 2026-12-18 14:16:39 |  |
| genomics_silver_reference | genetic_test | MANAGED | 512638 | 1 | 20480963 | 19.53 | 2026-12-20 13:19:28 |  |
| genomics_silver_reference | ontology_relation | MANAGED | 2115093 | 1 | 93494022 | 89.16 | 2026-12-20 00:57:46 |  |
| genomics_silver_reference | protein_feature | MANAGED | 552649 | 2 | 47277044 | 45.09 | 2026-12-20 00:57:39 |  |
| genomics_silver_reference | protein_gene_link | MANAGED | 491096 | 1 | 19666260 | 18.76 | 2026-12-20 13:16:58 |  |
| knowledge | chunks | MANAGED | 233131 | 9 | 402202307 | 383.57 | 2026-12-10 19:35:58 |  |
| knowledge | rerank_scores | MANAGED | 5453 | 5 | 210864 | 0.2 | 2026-11-27 01:51:44 |  |
| knowledge | wikipedia_article | MANAGED | 4428568 | 86 | 5140254102 | 4902.13 | 2026-12-14 22:55:19 |  |
| knowledge | wikipedia_chunks | MANAGED | 209100 | 6 | 358528560 | 341.92 | 2026-12-12 01:23:58 |  |
| knowledge | wikipedia_clickstream | MANAGED | 22509883 | 8 | 416603885 | 397.3 | 2026-12-14 22:55:38 |  |
| knowledge | wikipedia_edges | MANAGED | 10099 | 1 | 202824 | 0.19 | 2026-12-10 19:23:56 |  |
| knowledge | wikipedia_entity_lead | MANAGED | 14421 | 8 | 21062862 | 20.09 | 2026-12-03 00:40:04 |  |
| knowledge | wikipedia_selected | MANAGED | 37960 | 1 | 69814669 | 66.58 | 2026-12-14 22:55:28 |  |
| ml_datasets_shared | dataset_manifest | MANAGED | 61 | 26 | 246317 | 0.23 | 2026-12-02 20:10:13 |  |
| ml_datasets_shared | feature_contract | MANAGED | 5869 | 59 | 209540 | 0.2 | 2026-12-02 19:14:30 |  |
| ml_datasets_shared | gate_results | MANAGED | 1142 | 6 | 28760 | 0.03 | 2026-12-02 20:06:01 |  |
| ml_datasets_shared | imputer_parameters | MANAGED | 13034 | 51 | 553228 | 0.53 | 2026-12-02 19:14:34 |  |
| ml_datasets_shared | mask_specification | MANAGED | 14 | 1 | 4115 | 0.0 | 2026-12-02 19:15:17 |  |
| ml_datasets_shared | null_class_registry | MANAGED | 4909 | 59 | 277141 | 0.26 | 2026-12-02 19:14:48 |  |
| ml_datasets_shared | partition_manifest | MANAGED | 254497449 | 114 | 7063239305 | 6736.03 | 2026-12-10 15:37:07 |  |
| ml_models | approval_spec | MANAGED | 42 | 3 | 10650 | 0.01 | 2026-11-22 17:56:10 |  |
| ml_models | candidate_results | MANAGED | 2073 | 2 | 40222 | 0.04 | 2026-12-07 16:45:45 |  |
| ml_models | candidate_selection | MANAGED | 168 | 3 | 19840 | 0.02 | 2026-12-07 16:46:14 |  |
| ml_models | evaluation_flags | MANAGED | 26 | 3 | 11477 | 0.01 | 2026-11-23 12:49:48 |  |
| ml_models | evaluation_results | MANAGED | 4241 | 9 | 110826 | 0.11 | 2026-12-07 17:55:15 |  |
| ml_models | evaluation_run_context | MANAGED | 228 | 11 | 66155 | 0.06 | 2026-11-23 12:19:05 |  |
| ml_models | evaluation_spec | MANAGED | 55 | 6 | 15220 | 0.01 | 2026-11-22 18:05:55 |  |
| ml_models | flags | MANAGED | 226 | 13 | 79594 | 0.08 | 2026-12-07 20:48:43 |  |
| ml_models | library_availability | MANAGED | 9 | 1 | 2002 | 0.0 | 2026-12-06 19:10:09 |  |
| ml_models | model_approval | MANAGED | 168 | 3 | 38671 | 0.04 | 2026-12-07 18:44:59 |  |
| ml_models | model_predictions | MANAGED | 6447584 | 3 | 110425684 | 105.31 | 2026-12-14 20:03:45 |  |
| ml_models | model_registry | MANAGED | 186 | 6 | 91430 | 0.09 | 2026-12-07 19:12:14 |  |
| ml_models | model_spec | MANAGED | 118 | 12 | 47431 | 0.05 | 2026-12-06 19:15:46 |  |
| ml_models | monitoring_flags | MANAGED | 84 | 8 | 36084 | 0.03 | 2026-11-23 14:31:23 |  |
| ml_models | monitoring_results | MANAGED | 17336 | 20 | 172801 | 0.16 | 2026-12-07 20:48:10 |  |
| ml_models | monitoring_spec | MANAGED | 18 | 3 | 7897 | 0.01 | 2026-11-22 17:56:22 |  |
| ml_models | monitoring_triggers | MANAGED | 18 | 15 | 62206 | 0.06 | 2026-11-23 14:31:42 |  |
| ml_models | reference_profile | MANAGED | 2881 | 1 | 94375 | 0.09 | 2026-12-07 20:13:45 |  |
| ml_models | registry_check | MANAGED | 96 | 3 | 23199 | 0.02 | 2026-12-07 19:39:35 |  |
| ml_models | run_context | MANAGED | 487 | 2 | 30860 | 0.03 | 2026-12-07 17:55:13 |  |
| ml_models | scoring_requests | MANAGED | 811 | 15 | 87417 | 0.08 | 2026-11-23 14:39:39 |  |
| ml_models | task_run_context | MANAGED | 210 | 24 | 130750 | 0.12 | 2026-11-22 22:48:25 |  |
| quality | field_class_registry | MANAGED | 4482 | 5 | 48738 | 0.05 | 2026-11-29 15:00:01 |  |
| quality | pipeline_watermarks | MANAGED | 3756 | 1 | 62265 | 0.06 | 2026-12-08 12:51:23 |  |
| quality | quality_audit_log | MANAGED | 16529 | 25 | 250440 | 0.24 | 2026-12-10 19:43:36 |  |
| quality | quarantine | MANAGED | 1886984 | 1 | 38992997 | 37.19 | 2026-11-30 21:27:27 |  |
| shared_conformed | dim_date | MANAGED | 50768 | 1 | 13697 | 0.01 | 2026-12-08 12:50:50 |  |
| shared_conformed | dim_geography | MANAGED | 17 | 1 | 3302 | 0.0 | 2026-11-29 15:01:29 |  |
| shared_conformed | dim_place | MANAGED | 218 | 1 | 26702 | 0.03 | 2026-12-08 12:50:55 |  |
| shared_conformed | dim_time | MANAGED | 1440 | 2 | 5387 | 0.01 | 2026-11-29 15:01:28 |  |
| shared_conformed | dim_weather_context | MANAGED | 0 | 0 | 0 | 0.0 | 2026-11-15 19:42:21 |  |
| shared_conformed | geo_plz_gemeinde_xref | MANAGED | 0 | 0 | 0 | 0.0 | 2026-11-15 19:42:20 |  |
| shared_conformed | metric_definition | MANAGED | 21 | 1 | 5833 | 0.01 | 2026-12-08 12:51:08 |  |
| shared_conformed | ref_energy_carrier | MANAGED | 44 | 1 | 3262 | 0.0 | 2026-12-08 12:50:42 |  |
| shared_conformed | ref_energy_carrier_map | MANAGED | 105 | 1 | 9882 | 0.01 | 2026-12-08 12:50:35 |  |
| shared_conformed | ref_measure | MANAGED | 1967 | 1 | 96938 | 0.09 | 2026-12-08 12:50:47 |  |
| shared_conformed | series_coverage | MANAGED | 5834286 | 5 | 230078733 | 219.42 | 2026-12-15 13:32:29 |  |

## Volumes

| schema | volume | type |
|---|---|---|
| bronze | datasets | MANAGED |
| bronze | landing | MANAGED |
| energy_ml_models | foundation_models | MANAGED |
| energy_ml_models | model_libraries | MANAGED |
| knowledge | models | MANAGED |
| knowledge | rerank | MANAGED |

## Errors (0)

None.
