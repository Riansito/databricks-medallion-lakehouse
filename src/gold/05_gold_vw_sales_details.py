# Databricks notebook source
# DBTITLE 1,Cell 1
import os

from pyspark.sql.functions import concat, lit

CATALOG_NAME = os.getenv("CATALOG_NAME", "sales_api")


def vw_sales_details(fact_sales, fact_items_sales, dim_users, dim_products):
    """Consolida o Star Schema da Gold na visão analítica vw_sales_details."""
    return (
        fact_items_sales.join(
            fact_sales, fact_items_sales.id_sales == fact_sales.id, "inner"
        )
        .join(dim_users, fact_sales.id_client == dim_users.id, "inner")
        .join(dim_products, fact_items_sales.id_product == dim_products.id, "inner")
        .select(
            fact_sales.id.alias("id_sale"),
            fact_sales.id_client,
            concat(dim_users.firstName, lit(" "), dim_users.lastName).alias(
                "client_name"
            ),
            dim_users.age.alias("client_age"),
            dim_users.gender.alias("client_gender"),
            dim_users.city.alias("client_city"),
            dim_users.state.alias("client_state"),
            dim_users.country.alias("client_country"),
            fact_items_sales.id_product,
            dim_products.title.alias("product_name"),
            dim_products.category.alias("product_category"),
            dim_products.brand.alias("product_brand"),
            dim_products.rating.alias("product_rating"),
            dim_products.price.cast("double").alias("unit_price"),
            fact_items_sales.quantity.cast("int").alias("quantity"),
            fact_items_sales.total.cast("double").alias("item_total"),
            fact_items_sales.discountedTotal.cast("double").alias(
                "item_discounted_total"
            ),
        )
    )


if __name__ == "__main__":
    # 1. Carregar tabelas Fato e Dimensão da camada Gold
    fact_sales_df = spark.read.table(f"{CATALOG_NAME}.gold.fact_sales")
    fact_items_df = spark.read.table(f"{CATALOG_NAME}.gold.fact_sales_items")
    dim_users_df = spark.read.table(f"{CATALOG_NAME}.gold.dim_users")
    dim_products_df = spark.read.table(f"{CATALOG_NAME}.gold.dim_products")

    # 2. Consolidar e salvar visão analítica na Gold
    df_gold = vw_sales_details(
        fact_sales_df, fact_items_df, dim_users_df, dim_products_df
    )

    df_gold.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).saveAsTable(f"{CATALOG_NAME}.gold.vw_sales_details")

    # COMMAND ----------

    display(df_gold)
