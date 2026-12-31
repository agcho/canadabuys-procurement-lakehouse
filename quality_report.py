# Databricks notebook source
worst = 0.0
for t in ["awards", "contract_history"]:
    good = spark.table(f"procurement.silver.{t}").count()
    bad = spark.table(f"procurement.silver.{t}_quarantine").count()
    assert good > 0, f"{t} is empty"
    pct = round(100 * bad / (good + bad), 2)
    print(t, "passed", good, "quarantined", bad, f"({pct}%)")
    worst = max(worst, pct)
dbutils.jobs.taskValues.set(key="rejected_pct", value=worst)
