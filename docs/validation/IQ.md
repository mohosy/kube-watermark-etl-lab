# IQ (Installation Qualification)

## Objective
Verify installation of Kubernetes components.

## Procedure
- `make bootstrap`
- `make deploy`

## Evidence
- Namespaces exist: airflow, minio, spark, postgres.
- `pipeline-secrets` exists in airflow namespace.
