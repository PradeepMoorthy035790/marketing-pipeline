# Databricks notebook source
# MAGIC %md
# MAGIC # Kafka connection check: can this workspace reach Confluent Cloud?
# MAGIC Run it as it is before you sign up. It opens a connection to Confluent's public address
# MAGIC and closes it again. It sends no login and needs no keys.
# MAGIC Later, type your own cluster's address in the `bootstrap` box and run it again.

# COMMAND ----------

# The default is a Confluent address in AWS us-east-2 that public tutorials use.
dbutils.widgets.text("bootstrap", "pkc-ep9mm.us-east-2.aws.confluent.cloud:9092")

# COMMAND ----------

import socket
import ssl


def check(name, address):
    host, port = address.strip().rsplit(":", 1)
    try:
        with socket.create_connection((host, int(port)), timeout=15) as sock:
            with ssl.create_default_context().wrap_socket(sock, server_hostname=host):
                print(f"OK       {name}")
                return True
    except OSError as error:
        print(f"BLOCKED  {name}: {error}")
        return False


website = check("Confluent website (port 443)", "confluent.cloud:443")
kafka = check("Confluent Kafka (port 9092)", dbutils.widgets.get("bootstrap"))

# COMMAND ----------

if kafka:
    print("Open. Databricks can reach Confluent Kafka.")
elif website:
    print("Unclear. The website is open but the Kafka address did not answer.")
else:
    print("Blocked. Databricks cannot reach Confluent.")
