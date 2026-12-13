import importlib

dim_users = getattr(importlib.import_module("gold.01_gold_dim_users"), "dim_users")
dim_products = getattr(
    importlib.import_module("gold.02_gold_dim_products"), "dim_products"
)
fact_sales = getattr(importlib.import_module("gold.03_gold_fact_sales"), "fact_sales")
fact_sales_items = getattr(
    importlib.import_module("gold.04_gold_fact_sales_items"), "fact_sales_items"
)
vw_sales_details = getattr(
    importlib.import_module("gold.05_gold_vw_sales_details"), "vw_sales_details"
)


def test_gold_star_schema_and_vw_sales_details(spark):
    silver_users = spark.createDataFrame(
        [
            (
                97,
                "John",
                "Doe",
                30,
                "M",
                "john@example.com",
                "New York",
                "NY",
                "USA",
                "user",
            )
        ],
        [
            "id",
            "firstName",
            "lastName",
            "age",
            "gender",
            "email",
            "city",
            "state",
            "country",
            "role",
        ],
    )

    silver_products = spark.createDataFrame(
        [
            (
                59,
                "Product 1",
                "Category A",
                "Brand Z",
                "SKU-1",
                20.0,
                10.0,
                15,
                4.5,
                200,
                "In Stock",
                "30 days",
                1,
                "Desc",
            )
        ],
        [
            "id",
            "title",
            "category",
            "brand",
            "sku",
            "price",
            "discountPercentage",
            "stock",
            "rating",
            "weight",
            "availabilityStatus",
            "returnPolicy",
            "minimumOrderQuantity",
            "description",
        ],
    )

    silver_sales = spark.createDataFrame(
        [(1, 97, 20.0, 18.0, 1, 1)],
        [
            "id",
            "id_client",
            "total",
            "discountedTotal",
            "totalProducts",
            "totalQuantity",
        ],
    )

    silver_sales_items = spark.createDataFrame(
        [(100, 1, 97, 59, 20.0, 1, 20.0, 18.0, 10.0)],
        [
            "id",
            "id_sales",
            "id_client",
            "id_product",
            "price",
            "quantity",
            "total",
            "discountedTotal",
            "discountPercentage",
        ],
    )

    df_dim_users = dim_users(silver_users)
    df_dim_products = dim_products(silver_products)
    df_fact_sales = fact_sales(silver_sales)
    df_fact_sales_items = fact_sales_items(silver_sales_items)

    assert df_dim_users.collect()[0]["full_name"] == "John Doe"
    assert df_dim_products.collect()[0]["title"] == "Product 1"
    assert df_fact_sales.collect()[0]["discountedTotal"] == 18.0
    assert df_fact_sales_items.collect()[0]["id_product"] == 59

    result_df = vw_sales_details(
        df_fact_sales, df_fact_sales_items, df_dim_users, df_dim_products
    )

    row = result_df.collect()[0]
    assert row["id_sale"] == 1
    assert row["client_name"] == "John Doe"
    assert row["product_name"] == "Product 1"
    assert row["quantity"] == 1
    assert row["item_total"] == 20.0
    assert row["item_discounted_total"] == 18.0
