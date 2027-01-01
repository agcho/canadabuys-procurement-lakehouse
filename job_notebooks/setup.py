# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
spark.sql("CREATE CATALOG IF NOT EXISTS procurement")
for s in ["bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS procurement.{s}")
spark.sql("CREATE VOLUME IF NOT EXISTS procurement.bronze.landing")
for f in ["awards", "history"]:
    dbutils.fs.mkdirs(f"/Volumes/procurement/bronze/landing/{f}")
