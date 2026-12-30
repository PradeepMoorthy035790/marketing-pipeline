# Marketing Funnel Pipeline

Which channels bring visitors who buy, and where do the rest drop off?

This pipeline processes Google Analytics 4 events from the Google Merchandise Store
(public sample, November 2020 to January 2021). It runs entirely in the cloud.

    GitHub (all code)
       |-- Databricks Git folder:  BigQuery API -> Volume -> bronze -> silver -> gold
       |-- Kafka (optional):       BigQuery API -> Kafka topic -> bronze_kafka -> silver
       |                           (a hosted service, or Apache Kafka on the AWS notebook)
       |-- AWS SageMaker notebook: gold -> S3 -> Athena

| Layer | Contents |
|---|---|
| Bronze | Raw events, loaded incrementally with Auto Loader |
| Silver | Parsed JSON, cleaned values, one row per event, loaded with MERGE |
| Gold | One row per session, plus daily channel and funnel totals |

## Run it

1. **Databricks:** add this repo as a Git folder. Run `notebooks/00_connection_check`.
2. **Google Cloud:** create a project and a service account with the BigQuery Job User role.
   Download its JSON key.
3. **Databricks:** run `00_setup`, upload the key to the `private` Volume, and run the last
   cell again. It stores the key as a secret and deletes the file.
4. Run `01_ingest`, `02_bronze`, `03_silver`, `04_gold` and `05_quality_checks` in order.
5. Change the `start` and `end` boxes in `01_ingest` to load more days, then run the
   notebooks again. Only new data is added.
6. **AWS:** create a SageMaker AI notebook instance (`ml.t3.medium`, platform
   `notebook-al2023-v2`) with this repo as its Git repository.
   Its role needs `AmazonSageMakerFullAccess` and `AmazonAthenaFullAccess`.
   In Databricks, create a short-lived access token with the `sql` scope.
   Run `aws/gold_to_athena.ipynb`, then stop the instance.

7. **Kafka (optional):** replay one more day of events as a stream, using Confluent Cloud
   or Redpanda Serverless, which speaks the Kafka protocol.
   Run `00_kafka_connection_check` for your choice. Create a cluster on AWS and a login for it:
   an API key in Confluent, or a user with full permissions in Redpanda. Put the login in a
   text file as `00_kafka_setup` describes, upload it to the `private` Volume and run `00_kafka_setup`.
   Then run `06_kafka_replay`, `07_kafka_bronze`, and `03_silver` to `05_quality_checks` again.
   Delete the cluster when you finish.

   **Without a Kafka account:** run Apache Kafka on the AWS notebook instance instead.
   Run `06_aws_kafka_export` in Databricks, then `aws/kafka_replay.ipynb` on AWS with a
   short-lived token that has the `files` scope, then `07_aws_kafka_bronze` and `03_silver` to
   `05_quality_checks` in Databricks. Stop the instance when you finish.

If step 1 says Google is blocked, use `aws/ingest_from_aws.ipynb` in place of `01_ingest`.
Never commit tokens or keys.

## Tests

GitHub Actions runs the tests on every push. They use made-up events and stand-ins for the
cloud services.

## Limits

- Channel means how the visitor was first acquired, not every channel they used.
- There is no ad spend, so the project does not report return on ad spend.
- Google obfuscated the data, so some totals may not agree with each other.
- This is historical data. The Kafka step replays a past day; it is not a live feed.
