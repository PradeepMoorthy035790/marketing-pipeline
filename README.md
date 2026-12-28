# Marketing Funnel Pipeline

Which channels bring visitors who buy, and where do the rest drop off?

This pipeline processes Google Analytics 4 events from the Google Merchandise Store
(public sample, November 2020 to January 2021). It runs entirely in the cloud.

    GitHub (all code)
       |-- Databricks Git folder:  BigQuery API -> Volume -> bronze -> silver -> gold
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
   Let it create a new role, which comes with `AmazonSageMakerFullAccess`. The role also needs
   `AmazonAthenaFullAccess`. The newer AWS sign-up hides the IAM Roles page, so attach it in
   AWS CloudShell. Use your instance's name and region, because CloudShell may start in another
   region:

       ROLE=$(aws sagemaker describe-notebook-instance --region us-east-2 --notebook-instance-name marketing-notebook --query RoleArn --output text)
       aws iam attach-role-policy --role-name "${ROLE##*/}" --policy-arn arn:aws:iam::aws:policy/AmazonAthenaFullAccess

   In Databricks, create a short-lived access token with the `sql` scope.
   Run `aws/gold_to_athena.ipynb`, then stop the instance.

If step 1 says Google is blocked, use `aws/ingest_from_aws.ipynb` in place of `01_ingest`.
Never commit tokens or keys.

## Tests

GitHub Actions runs the tests on every push. They use made-up events and stand-ins for the
cloud services.

## Limits

- Channel means how the visitor was first acquired, not every channel they used.
- There is no ad spend, so the project does not report return on ad spend.
- Google obfuscated the data, so some totals may not agree with each other.
- This is historical data, not a live feed.
