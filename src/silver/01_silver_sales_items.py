# Databricks notebook source
# DBTITLE 1,Cell 1
import os

import dlt
from pyspark.sql.functions import explode, monotonically_increasing_id, round

CATALOG_NAME = os.getenv("CATALOG_NAME", "sales_api")

# COMMAND ----------


# DBTITLE 1,Cell 2
@dlt.table(
    name="sales_items",
    comment="Tabela padronizada de itens de venda - Camada Silver",
)
def sales_items():
    """Explode e padroniza os itens dos carrinhos da camada Bronze."""
    df = spark.read.table(f"{CATALOG_NAME}.bronze.carts")

    df_items = df.select("id", "userId", explode("products").alias("produto"))

    return df_items.select(
        df_items["id"].alias("id_sales"),
        df_items["userId"].alias("id_client"),
        df_items["produto"]["id"].alias("id_product"),
        df_items["produto"]["price"].alias("price"),
        df_items["produto"]["quantity"].alias("quantity"),
        round(df_items["produto"]["total"], 2).alias("total"),
        round(df_items["produto"]["discountedTotal"], 2).alias("discountedTotal"),
        round(df_items["produto"]["discountPercentage"], 2).alias("discountPercentage"),
    ).withColumn("id", monotonically_increasing_id())


# COMMAND ----------
