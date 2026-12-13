# Databricks notebook source
# DBTITLE 1,Cell 1
import os

CATALOG_NAME = os.getenv("CATALOG_NAME", "sales_api")


def fact_sales(silver_sales):
    """Constrói a tabela fato de vendas (nível pedido) na camada Gold."""
    return silver_sales.select(
        silver_sales.id,
        silver_sales.id_client,
        silver_sales.total.cast("double").alias("total"),
        silver_sales.discountedTotal.cast("double").alias("discountedTotal"),
        silver_sales.totalProducts.cast("int").alias("totalProducts"),
        silver_sales.totalQuantity.cast("int").alias("totalQuantity"),
    )


if __name__ == "__main__":
    silver_sales = spark.read.table(f"{CATALOG_NAME}.silver.sales")
    df_fact_sales = fact_sales(silver_sales)

    df_fact_sales.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(f"{CATALOG_NAME}.gold.fact_sales")

    # COMMAND ----------

    display(df_fact_sales)
