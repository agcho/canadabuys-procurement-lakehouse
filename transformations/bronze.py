import re
from pyspark import pipelines as dp

def bronze(folder, table):
    @dp.table(name=f"procurement.bronze.{table}")
    def _():
        df = (spark.readStream.format("cloudFiles").option("cloudFiles.format", "csv")
              .option("header", "true").option("multiLine", "true").option("escape", '"')
              .option("cloudFiles.schemaLocation", f"/Volumes/procurement/bronze/landing/_schema/{table}")
              .load(f"/Volumes/procurement/bronze/landing/{folder}"))
        clean = lambda c: re.sub(r"[^0-9a-z_]+", "_", c.lower()).strip("_")
        return df.selectExpr(*[f"`{c}` as {clean(c)}" for c in df.columns],
                             "_metadata.file_path as source_file")

for folder, table in [("awards", "awards"), ("history", "contract_history")]:
    bronze(folder, table)

