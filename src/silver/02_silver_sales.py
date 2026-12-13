# Databricks notebook source
# DBTITLE 1,Cell 1
import os

import dlt

CATALOG_NAME = os.getenv("CATALOG_NAME", "sales_api")

# COMMAND ----------


# DBTITLE 1,Cell 2
@dlt.table(name="sales", comment="Tabela padronizada de vendas - Camada Silver")
def sales():
    """Seleciona e padroniza os cabeçalhos de venda da camada Bronze."""
    df = spark.read.table(f"{CATALOG_NAME}.bronze.carts")

    return df.select(
        "id",
        df["userId"].alias("id_client"),
        "total",
        "discountedTotal",
        "totalProducts",
        "totalQuantity",
    )


# COMMAND ----------
