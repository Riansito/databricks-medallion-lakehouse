# Databricks notebook source
# DBTITLE 1,Cell 1
import os

CATALOG_NAME = os.getenv("CATALOG_NAME", "sales_api")


def fact_sales_items(silver_sales_items):
    """Constrói a tabela fato de itens de venda na camada Gold."""
    return silver_sales_items.select(
        silver_sales_items.id,
        silver_sales_items.id_sales,
        silver_sales_items.id_client,
        silver_sales_items.id_product,
        silver_sales_items.price.cast("double").alias("price"),
        silver_sales_items.quantity.cast("int").alias("quantity"),
        silver_sales_items.total.cast("double").alias("total"),
        silver_sales_items.discountedTotal.cast("double").alias("discountedTotal"),
        silver_sales_items.discountPercentage.cast("double").alias(
            "discountPercentage"
        ),
    )


if __name__ == "__main__":
    silver_sales_items = spark.read.table(f"{CATALOG_NAME}.silver.sales_items")
    df_fact_sales_items = fact_sales_items(silver_sales_items)

    df_fact_sales_items.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(f"{CATALOG_NAME}.gold.fact_sales_items")

    # COMMAND ----------

    display(df_fact_sales_items)
