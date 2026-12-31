# CanadaBuys lakehouse: Declarative Pipeline + Job

Job flow: setup > medallion pipeline > quality_report > quality_gate (under 10% quarantined) > publish_grants

## Run
1. If you ran the earlier notebooks, drop the `procurement.bronze`, `silver` and `gold` tables first. A pipeline cannot take over existing tables. Keep the landing volume.
2. Put this folder in your workspace (a Git folder works well). Run `job_notebooks/setup.py`, then upload the CSVs to `landing/awards/` and `landing/history/`.
3. Deploy the bundle from the workspace, or with `databricks bundle deploy`, then run `canadabuys_daily`.
4. Build the dashboard from `dashboard.sql` and add a dashboard task after `publish_grants`.

The gate controls the grant step only: gold tables are already refreshed when it runs, and earlier grants remain.
The schedule is paused in development mode; unpause it in the job's page.

## Screenshots
Pipeline graph with expectation results; job run graph; quality report output; grants; dashboard.
