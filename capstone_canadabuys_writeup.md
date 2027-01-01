# Capstone: CanadaBuys Procurement Lakehouse

**Aung Cho**

The pipeline shows who the federal government buys from, how much and how spending changes, using CanadaBuys award notices and contract history. **[Built]** means the code or configuration is written. **[In progress]** means it is not finished.

## 1. Pipeline map

1. **Ingestion [Built]:** CanadaBuys CSV files are uploaded to a volume (`landing/awards` and `landing/history`).
2. **Bronze [Built]:** raw records are loaded into the bronze schema.
3. **Silver [Built]:** records are cleaned, validated and deduplicated; rejected rows are quarantined.
4. **Gold [Built]:** `fact_awards`, `buyer_spend` and `supplier_spend` support reporting.
5. **Governance [Built]:** Unity Catalog controls access; a grants task publishes read access.
6. **Scheduling [Built; schedule paused in development]:** the Workflows job `canadabuys_daily` runs the stages.
7. **Dashboard [In progress]:** a Databricks SQL dashboard shows totals, trends, suppliers, departments and categories.

## 2. Feature mapping

| Stage | Databricks feature | Why it fits |
| --- | --- | --- |
| Ingestion | Auto Loader with a Unity Catalog volume | It processes each new file once without manual tracking. |
| Bronze | Delta Lake table (medallion bronze) | It keeps raw records so later layers can be rebuilt. |
| Silver | Lakeflow Declarative Pipelines with expectations | Quality rules sit with the transformation and their results are visible. |
| Gold | Medallion gold tables | Prepared tables keep dashboard queries short and consistent. |
| Governance | Unity Catalog grants and lineage | Access and data origin are managed in one place. |
| Scheduling | Workflows (Lakeflow Jobs) | Task dependencies and conditions control what runs next. |

## 3. Data quality and governance

**Quality checks between Silver and Gold:** Silver validates and deduplicates records before Gold uses them. The job then measures the percentage of rejected rows, and a quality gate allows grants to be published only when it is **under 10%**. The gate controls the grant step only: Gold is already refreshed when it runs, and earlier grants remain.

**Access to Gold:** catalog `procurement`, schema `gold`. Readers need these privileges and get no grant on Bronze or Silver:

```sql
GRANT USE CATALOG ON CATALOG procurement TO `analysts`;
GRANT USE SCHEMA ON SCHEMA procurement.gold TO `analysts`;
GRANT SELECT ON SCHEMA procurement.gold TO `analysts`;
```

## 4. Scheduling

The job `canadabuys_daily` uses a **schedule trigger**: 06:00 every day, America/Moncton. It is paused in development mode and can be started manually. Task order, each depending on the one before:

`setup` → `medallion` (pipeline, 1 retry) → `quality_report` → `quality_gate` → `publish_grants`

`publish_grants` runs only when the gate result is true. A dashboard refresh task after `publish_grants` is planned.

## 5. Next 30 days

1. By day 10, complete five consecutive successful scheduled runs of `canadabuys_daily`.
2. By day 20, move the quality gate ahead of the Gold refresh and show that a bad test file leaves Gold unchanged.
3. By day 30, add supplier name matching and report how many name variants it merges.

**Certification path:** Databricks Certified Data Engineer Professional. I already hold the Associate, and the Professional level covers the orchestration, governance, testing and monitoring this project needs next.