# Databricks notebook source
for q in ["USE CATALOG ON CATALOG procurement", "USE SCHEMA ON SCHEMA procurement.gold",
          "SELECT ON SCHEMA procurement.gold"]:
    spark.sql(f"GRANT {q} TO `account users`")
display(spark.sql("SHOW GRANTS ON SCHEMA procurement.gold"))
