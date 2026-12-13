# Databricks notebook source
# DBTITLE 1,Cell 1
import os

from pyspark.sql.functions import concat, lit

CATALOG_NAME = os.getenv("CATALOG_NAME", "sales_api")


def dim_users(silver_users):
    """Constrói a dimensão de clientes na camada Gold."""
    return silver_users.select(
        silver_users.id,
        silver_users.firstName,
        silver_users.lastName,
        concat(silver_users.firstName, lit(" "), silver_users.lastName).alias(
            "full_name"
        ),
        silver_users.age.cast("int").alias("age"),
        silver_users.gender,
        silver_users.email,
        silver_users.city,
        silver_users.state,
        silver_users.country,
        silver_users.role,
    )


if __name__ == "__main__":
    silver_users = spark.read.table(f"{CATALOG_NAME}.silver.users")
    df_dim_users = dim_users(silver_users)

    df_dim_users.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(f"{CATALOG_NAME}.gold.dim_users")

    # COMMAND ----------

    display(df_dim_users)
