# Databricks notebook source
# DBTITLE 1,Cell 1
import os

CATALOG_NAME = os.getenv("CATALOG_NAME", "sales_api")


def dim_products(silver_products):
    """Constrói a dimensão de produtos na camada Gold."""
    return silver_products.select(
        silver_products.id.cast("int").alias("id"),
        silver_products.title,
        silver_products.category,
        silver_products.brand,
        silver_products.sku,
        silver_products.price.cast("double").alias("price"),
        silver_products.discountPercentage.cast("double").alias("discountPercentage"),
        silver_products.stock.cast("int").alias("stock"),
        silver_products.rating.cast("double").alias("rating"),
        silver_products.weight.cast("int").alias("weight"),
        silver_products.availabilityStatus,
        silver_products.returnPolicy,
        silver_products.minimumOrderQuantity.cast("int").alias("minimumOrderQuantity"),
        silver_products.description,
    )


if __name__ == "__main__":
    silver_products = spark.read.table(f"{CATALOG_NAME}.silver.products")
    df_dim_products = dim_products(silver_products)

    df_dim_products.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(f"{CATALOG_NAME}.gold.dim_products")

    # COMMAND ----------

    display(df_dim_products)
