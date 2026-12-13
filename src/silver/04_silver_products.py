# Databricks notebook source
# DBTITLE 1,Cell 1
import os

import dlt

CATALOG_NAME = os.getenv("CATALOG_NAME", "sales_api")

# COMMAND ----------

# DBTITLE 1,Cell 2


@dlt.table(name="products", comment="Tabela padronizada de produtos - Camada Silver")
def products():
    """Aplica tipagem e padronização nos produtos da camada Bronze."""
    df = spark.read.table(f"{CATALOG_NAME}.bronze.products")

    return df.select(
        df.id.cast("int"),
        df.title,
        df.category,
        df.price.cast("double"),
        df.discountPercentage.cast("double"),
        df.stock.cast("int"),
        df.rating.cast("double"),
        df.description,
        df.weight.cast("int"),
        df.returnPolicy,
        df.availabilityStatus,
        df.brand,
        df.sku,
        df.minimumOrderQuantity.cast("int"),
    )


# COMMAND ----------

# DBTITLE 1,Cell 3
