from pyspark import pipelines as dp
from pyspark.sql import functions as F, Window

RULES = {
    "has_reference": "reference IS NOT NULL",
    "has_supplier": "supplier IS NOT NULL",
    "valid_date": "awarded IS NOT NULL AND awarded <= current_date()",
    "valid_value": "value IS NOT NULL AND value >= 0",
}
PASS = " AND ".join(f"coalesce(({r}), false)" for r in RULES.values())
NUM = "try_cast(regexp_replace({},'[$, ]','') as decimal(18,2))"

def silver(table):
    @dp.temporary_view(name=f"{table}_latest")
    def latest():
        b = spark.read.table(f"procurement.bronze.{table}")
        b = b.select([F.trim(F.col(c)).alias(c) for c in b.columns])
        def col(*prefixes):
            for p in prefixes:
                hits = sorted([c for c in b.columns if c.startswith(p)], key=lambda c: not c.endswith("_eng"))
                if hits: return F.col(hits[0])
            raise ValueError(f"No column starts with {prefixes}")
        s = b.select(
            col("referencenumber").alias("reference"), col("amendmentnumber").alias("amendment"),
            col("publicationdate").alias("published"), col("contractawarddate").alias("awarded"),
            col("totalcontractvalue").alias("total"), col("contractamount").alias("amount"),
            col("supplierlegalname").alias("supplier"), col("contractingentityname").alias("buyer"),
            col("procurementcategory").alias("category"), col("awardstatus", "contractstatus").alias("status"),
            col("contractcurrency").alias("currency"))
        s = (s.withColumn("value", F.expr(f"coalesce(nullif({NUM.format('total')},0), {NUM.format('amount')})"))
              .withColumn("awarded", F.expr("try_cast(substr(awarded,1,10) as date)"))
              .withColumn("category", F.regexp_replace("category", r"\s+", " "))
              .fillna("Unknown", ["buyer", "category"]))
        w = Window.partitionBy("reference", "supplier").orderBy(
            F.expr("try_cast(amendment as int)").desc_nulls_last(), F.desc("published"))
        return (s.withColumn("rn", F.row_number().over(w))
                 .filter("rn = 1 AND (status IS NULL OR lower(status) NOT LIKE '%cancel%')").drop("rn"))

    @dp.materialized_view(name=f"procurement.silver.{table}")
    @dp.expect_all_or_drop(RULES)
    def clean():
        return spark.read.table(f"{table}_latest")

    @dp.materialized_view(name=f"procurement.silver.{table}_quarantine")
    def quarantine():
        return spark.read.table(f"{table}_latest").filter(f"NOT ({PASS})")

for table in ["awards", "contract_history"]:
    silver(table)
