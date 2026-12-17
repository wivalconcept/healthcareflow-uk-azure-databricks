# HealthcareFlow UK

End-to-end Azure data engineering and healthcare operations analytics portfolio project, using **synthetic healthcare data**. The project demonstrates batch ingestion, incremental processing, data quality, dimensional modelling, orchestration, audit logging and Power BI reporting.

> Development case study, not a live NHS system or real patient dataset.

## Architecture

![HealthcareFlow UK Azure data architecture](HealthcareFlow_UK_GitHub_Repository/architecture/HealthcareFlow_UK_Architecture.png)

**Data flow:** Synthetic CSV, JSON and Parquet sources → ADLS Gen2 upstream → Azure Data Factory → ADLS Gen2 landing → Databricks Bronze → Silver → Gold → Power BI.

ADF coordinates ingestion and Databricks job execution, polls job status and propagates failures. Unity Catalog provides the catalogue, schemas and volumes used by the pipeline.

## Engineering capabilities

- Metadata-driven ingestion of six datasets using ADF and Databricks Auto Loader with checkpoints.
- PySpark transformations: nested JSON flattening, standardisation, deterministic business-key deduplication and referential integrity checks.
- Delta Lake incremental updates, record reconciliation, rejected-record quarantine and duplicate tracking.
- Gold dimensional modelling: patients, hospitals, practitioners and dates; appointment, admission and waiting-list facts; analytical aggregates.
- Parameterised orchestration, audit history, failure logging, quality gates and controlled failure testing.
- GitHub Actions offline notebook source validation and separate Databricks regression testing.
- Power BI reporting with DAX measures and date, region and hospital filters.

## Recorded results

| Metric | Result |
|---|---:|
| Source/Bronze records across three batches | 65,936 |
| Clean Silver records | 63,956 |
| Rejected records | 1,205 |
| Duplicate or superseded records | 775 |
| Record-count reconciliation | 100% |
| Databricks regression tests | 17 passed, 0 failed |
| GitHub Actions | Successful second run (9 seconds) |

| Dataset | Bronze | Clean Silver |
|---|---:|---:|
| Patients | 5,350 | 5,185 |
| Hospitals | 36 | 31 |
| Practitioners | 550 | 530 |
| Appointments | 32,750 | 31,894 |
| Admissions | 16,450 | 15,924 |
| Waiting lists | 10,800 | 10,392 |
| **Total** | **65,936** | **63,956** |

The figures reflect recorded development results, not independently replicated production benchmarks.

## Power BI dashboards

### Executive overview

![Executive overview](HealthcareFlow_UK_GitHub_Repository/powerbi/01_Executive_Overview.png)

31,894 appointments, 80.4% completion rate, 7.6% no-show rate, 4,691 patients and 476 practitioners with appointments.

### Hospital and operational performance

![Hospital performance](HealthcareFlow_UK_GitHub_Repository/powerbi/02_Hospital_Performance.png)

15,924 admissions, 4,489 emergency admissions (28.2%), 14,536 registered beds and 5.5 average completed-stay days.

### Waiting list and patient access

![Waiting list and patient access](HealthcareFlow_UK_GitHub_Repository/powerbi/03_Waiting_List_Patient_Access.png)

10,392 referrals, 3,533 open waiting-list entries, 6,341 treated referrals, 90.4 average open waiting days and 71.6% within the synthetic target. These are simulated metrics, not actual NHS performance.

## Repository

- [Databricks notebooks](HealthcareFlow_UK_GitHub_Repository/notebooks/HealthcareFlow-UK/)
- [ADF JSON definitions](HealthcareFlow_UK_GitHub_Repository/adf/)
- [Architecture](HealthcareFlow_UK_GitHub_Repository/architecture/)
- [Offline tests](HealthcareFlow_UK_GitHub_Repository/tests/)
- [Power BI assets](HealthcareFlow_UK_GitHub_Repository/powerbi/)
- [Project case study (PDF)](HealthcareFlow_UK_GitHub_Repository/docs/HealthcareFlow_UK_Project_Report.pdf)
- [GitHub Actions workflow](.github/workflows/ci.yml)

## Offline validation

From the repository root, run:

```bash
cd HealthcareFlow_UK_GitHub_Repository
python -m unittest discover -s tests -v
```

Offline tests check exported notebook source and selected isolated logic; they do not run Spark, connect to Azure or deploy the pipeline. The Databricks regression suite is executed separately in the configured workspace.

For cloud execution, configure Azure storage, credentials, workspace paths, Unity Catalog and ADF linked services for your environment. Start with the configuration notebooks, run the initial load, and then execute incremental batches via orchestration. Review audit and quality-gate results before reporting. Keep secrets outside Git and stop unused compute.

## Scope and next improvements

The final repository changes and monitoring integration have not been re-run as a complete Azure deployment. Production hardening would include runtime parameter propagation, retry-safe audit persistence, initial-load bootstrap, handling changes to previously accepted records and environment-aware deployment configuration. In the hospital monthly chart, counts and rates should use separate scales or separate visuals.

## Technology stack

Azure Data Lake Storage Gen2 · Azure Data Factory · Azure Databricks · Apache Spark / PySpark · Delta Lake · Unity Catalog · Python · SQL · GitHub Actions · Power BI · DAX

**Author:** Valentine Nwike
