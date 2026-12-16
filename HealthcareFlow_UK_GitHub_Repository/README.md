# HealthcareFlow UK | Azure Data Engineering

An end-to-end, healthcare operations data engineering portfolio project using synthetic UK healthcare data. It demonstrates ingestion, validation, incremental processing, dimensional modelling, orchestration, monitoring and automated regression checks on Azure.

> Development/training project, not a clinical system or an NHS deployment. No real patient data is used.

## Architecture

```mermaid
flowchart LR
    S[Synthetic source generators] --> U[ADLS Gen2 upstream]
    U --> A[Azure Data Factory copy]
    A --> L[ADLS Gen2 landing]
    L --> B[Databricks Auto Loader / Bronze]
    B --> V[Silver standardisation & quality rules]
    V --> Q[Rejected / duplicate snapshots]
    V --> M[Silver Delta MERGE]
    M --> G[Gold star schema & aggregates]
    G -. planned reporting .-> P[Power BI]
    A -. Jobs API / polling .-> O[Databricks workflow]
    O -. orchestrates .-> B
    O -. orchestrates .-> M
    O -. orchestrates .-> G
    O --> T[Audit & failure logs]
    V --> T
    G --> T
```

## Technology stack

Azure Data Factory · Azure Data Lake Storage Gen2 · Azure Databricks · PySpark · Delta Lake · Unity Catalog · Python · SQL · GitHub Actions

## Recorded project outcomes

These figures are historical development-run results reported during the project, not measurements produced by the offline CI workflow.

| Metric | Result |
|---|---:|
| Bronze records after batch 003 | 65,936 |
| Clean Silver records | 63,956 |
| Rejected records | 1,205 |
| Duplicate or superseded records | 775 |
| Record-count reconciliation | 100% |
| Databricks regression tests passed | 17 / 17 |
| Offline repository checks passed locally | 10 / 10 |

All Bronze records were accounted for across the three Silver outputs; reconciliation does not mean all source records were accepted.

### Source datasets

| Dataset | Source format | Business key |
|---|---|---|
| Patients | CSV | PatientID |
| Hospitals | CSV | HospitalID |
| Practitioners | Parquet | PractitionerID |
| Appointments | Nested JSON | AppointmentID |
| Admissions | Parquet | AdmissionID |
| Waiting lists | CSV | ReferralID |

### Incremental processing exercise

- Initial Bronze load: 60,930 records including deliberately injected duplicates.
- Batch 002: 4,095 source records (3,720 planned new records and 375 planned updates). Delta Time Travel and business KPI validation were exercised.
- Batch 003: 911 newly generated source records. An initial orchestration failure was investigated and a subsequent workflow replay succeeded.
- Checkpoints and Auto Loader were used to prevent repeated ingestion of previously processed files.
- Silver performs full Bronze snapshot deduplication and conditional Delta MERGE; Gold tables are rebuilt from Silver. Quarantine tables are current snapshots, not append-only histories.

## Engineering highlights

- Metadata-driven ingestion for six datasets and nested appointment JSON flattening.
- Referential and business rule validation, quarantine outputs and deterministic deduplication.
- Conditional upserts, Delta history metrics, and reconciled data quality gates.
- Patient analytical data minimisation and deterministic surrogate keys (not a production anonymisation guarantee).
- Four Gold dimensions, three fact tables, and four business aggregations for appointments, inpatient activity, waiting performance and hospitals.
- Pipeline execution audits, controlled failure propagation and a 17-check Databricks regression suite.

## Repository layout

```text
notebooks/HealthcareFlow-UK/
  00_Configuration/   Project and Unity Catalog setup
  01_Source_Data/     Synthetic dataset generators
  02_Bronze/          Auto Loader and ingestion validation
  03_Silver/          Utility functions, transformations, quality gate
  04_Gold/            Dimensions, facts, aggregates, validation
  05_Orchestration/   Workflow stages and final quality gate
  06_Monitoring/      Operational and failure auditing
  07_Testing/         Controlled failure and regression notebooks
  08_Incremental/     Batch experiments and incremental validation
tests/                Offline source and mocked-function tests
.github/workflows/   Automated offline checks
docs/                 Setup, review notes and limitations
adf/                  ADF export pending
architecture/        Architecture notes
powerbi/             Reporting artefacts pending
```

## Run the offline checks

Python 3.11+; no Azure login, Spark or paid compute is required.

```bash
python -m unittest discover -s tests -v
```

GitHub Actions runs the same checks on pushes, pull requests and manual dispatch. These check notebook Python syntax, inventory, relative notebook references, configuration sanitisation, the dynamic duplicate check and mocked execution/failure behaviour. They do not execute Databricks magic cells, SQL, Delta MERGE or Spark data transformations.

## Reproduce the Databricks exercise

See [setup and execution considerations](docs/setup.md) before running any notebook. This repository is a sanitised snapshot of the final training workspace, not a fully automated clean-room deployment. It primarily reflects the incremental phase of the exercise.

## Review and limitations

See [export review](docs/export-review.md) for the changes made for repository publication, known runtime limitations and pending artefacts. ADF exported JSON, Databricks job definition and Power BI evidence are not included in the notebook archive. GitHub CI is configured but its hosted run has not yet been verified.

