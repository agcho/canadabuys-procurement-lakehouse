from pyspark import pipelines as dp
from pyspark.sql import functions as F

def gold(name, source, keys):
    @dp.materialized_view(name=f"procurement.gold.{name}")
    @dp.expect_or_fail("non_negative_total", "total_value >= 0")
    def _():
        s = spark.read.table(f"procurement.silver.{source}").filter("currency = 'CAD'")
        return (s.withColumn("month", F.trunc("awarded", "month")).groupBy(*keys)
                 .agg(F.count("*").alias("awards"), F.sum("value").alias("total_value")))

gold("buyer_spend", "awards", ["month", "buyer", "category"])
gold("supplier_spend", "awards", ["supplier", "category"])
gold("contract_history_spend", "contract_history", ["month", "buyer", "category"])

@dp.materialized_view(name="procurement.gold.fact_awards")
def fact_awards():
    return (spark.read.table("procurement.silver.awards").filter("currency = 'CAD'")
            .select("reference", "supplier", "buyer", "category", "awarded", "value"))
