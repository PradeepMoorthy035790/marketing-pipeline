# Databricks notebook source
# MAGIC %md
# MAGIC # Connection check: can this workspace reach Google?
# MAGIC Databricks Free Edition only allows some websites. Run this first. It needs no keys.

# COMMAND ----------

import urllib.error
import urllib.request

SITES = {
    "Python packages": "https://pypi.org/simple/pip/",
    "Google sign-in": "https://oauth2.googleapis.com/token",
    "BigQuery API": "https://bigquery.googleapis.com/discovery/v1/apis/bigquery/v2/rest",
}


def reachable(url):
    try:
        urllib.request.urlopen(url, timeout=15)
        return True
    except urllib.error.HTTPError:
        return True  # The site answered, so the network path is open.
    except OSError as error:
        print(f"{url}: {error}")
        return False


results = {name: reachable(url) for name, url in SITES.items()}
for name, ok in results.items():
    print(f"{'OK     ' if ok else 'BLOCKED'}  {name}")

# COMMAND ----------

if all(results.values()):
    print("All open. Use notebooks/01_ingest here in Databricks.")
else:
    print("Something is blocked. Run aws/ingest_from_aws.ipynb instead of 01_ingest.")
