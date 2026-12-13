# Databricks notebook source
# DBTITLE 1,Cell 1
import os

import dlt

CATALOG_NAME = os.getenv("CATALOG_NAME", "sales_api")


@dlt.table(name="users", comment="Tabela padronizada de usuarios - Camada Silver")
def users():
    """Carrega e padroniza os dados de usuários da camada Bronze."""
    return spark.read.table(f"{CATALOG_NAME}.bronze.users")
