# Databricks notebook source
# MAGIC %md
# MAGIC # Kafka connection check: can this workspace reach the Kafka service?
# MAGIC Pick the service at the top and run it before you sign up. It opens a connection to a
# MAGIC public address and closes it again. It sends no login and needs no keys.
# MAGIC Later, paste your own cluster's address in the `bootstrap` box and run it again.

# COMMAND ----------

# (website, Kafka address). The Kafka addresses are the ones public tutorials show.
# The Redpanda one is only a sample name, so it may fail even when the network is open.
SERVICES = {
    "Confluent": ("confluent.cloud:443", "pkc-ep9mm.us-east-2.aws.confluent.cloud:9092"),
    "Redpanda": ("cloud.redpanda.com:443", "abc.any.us-east-1.mpx.prd.cloud.redpanda.com:9092"),
}
dbutils.widgets.dropdown("service", "Confluent", list(SERVICES))
dbutils.widgets.text("bootstrap", "")

# COMMAND ----------

import socket
import ssl

service = dbutils.widgets.get("service")
site, sample = SERVICES[service]
own = dbutils.widgets.get("bootstrap").strip()


def check(name, address):
    host, port = address.rsplit(":", 1)
    try:
        with socket.create_connection((host, int(port)), timeout=15) as sock:
            print(f"OK       {name}: connected")
            with ssl.create_default_context().wrap_socket(sock, server_hostname=host):
                return True
    except ssl.SSLError as error:
        print(f"         The server answered but refused this name: {error}")
        return True  # The network path is open, which is what this checks.
    except OSError as error:
        print(f"FAILED   {name}: {error}")
        return False


website = check(f"{service} website (port 443)", site)
kafka = check(f"{service} Kafka (port 9092)", own or sample)

# COMMAND ----------

if kafka:
    print(f"Open. Databricks can reach {service} Kafka.")
elif not website:
    print(f"Blocked. Databricks cannot reach {service}.")
elif own:
    print("The website is open, but your cluster did not answer. Check the address you pasted.")
else:
    print("Unclear. The website is open, but the sample Kafka address did not answer.")
    print("Test again with your own cluster's address once you have one.")
