# Setup and safe execution

## Prerequisites

- Azure subscription, ADLS Gen2 storage, Azure Databricks workspace with Unity Catalog and a compatible Databricks Runtime.
- Storage credential and external location with appropriate access, including the upstream, landing and managed storage paths.
- ADF identity and permissions suitable for the source/landing copy and Databricks job invocation.
- Use a separate development environment and synthetic data only. Do not reuse a production catalog or delete existing checkpoints to retry a run.

## Configuration

Import the **HealthcareFlow-UK** notebook directory into the Databricks workspace, preserving all relative folder and notebook names. The orchestration configuration currently expects the parent folder name to be exactly `HealthcareFlow-UK`.

In `00_Configuration/00_Project_Configuration.py`, replace the storage account and container placeholders with your own names. In `01_Unity_Catalog_Setup.py`, replace the external-location placeholder. Make these changes in your private workspace; keep actual identifiers, tokens, credentials and access keys out of Git. The catalog `healthcareflow` is referenced literally in some diagnostic SQL cells; changing it requires reviewing those cells too.

## Execution sequence (training workflow)

1. Configure Unity Catalog, schemas and volumes. Create the failure logging table before orchestration; the failure logging initialization notebook also writes a labelled test event.
2. Generate the initial source datasets in dependency order from `01_Source_Data`. These generators include intentionally invalid or duplicate records.
3. Copy upstream files into the landing zone through ADF; ingest via Bronze Auto Loader with its persistent checkpoints.
4. Build Silver dimensions before facts, then validate Silver outputs. Build Gold dimensions before facts and aggregates; validate Gold outputs.
5. Capture the initial baseline **before** incremental generation. Generate the planned incremental batch, land it with ADF, and process against existing Delta targets.
6. Execute the orchestration tasks in order (Bronze, Silver dimensions, Silver facts, Silver validation, Gold, Gold validation, final quality gate). Use one shared batch/run identity and validate child notebook parameters.
7. Run the controlled failure test and regression suite separately from normal processing. Review persisted audit history.

## Important runtime caveats

The export reflects the final incremental workspace. The Silver utility currently forces incremental mode and its self-test reads already-created Silver targets; an initial deployment needs an explicit bootstrap path and guards for those tests. Gold uses a fixed incremental mode, and reference dates and several scenario-specific counts are fixed. Do not execute all folders indiscriminately; the generators can overwrite training source outputs, initial Silver persistence overwrites tables, and Gold refreshes tables. See the review notes.

## Azure cost controls

Keep ADF and Databricks schedules disabled unless deliberately needed. Run manually, terminate idle clusters and stop unused SQL warehouses after work. Review any networking resources in Azure Cost Management independently: stopping Spark does not stop storage or networking charges. The offline CI tests do not require any Azure resource to be running.
