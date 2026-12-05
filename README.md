# Rossmann Store Sales — ETL Group Project

Group 2 · CUNEF Universidad · Gregorio Pedro Atares, Javier Martín San Antonio and Jaime Méndez Rodríguez de Tembleque

This project prepares daily sales, store characteristics and German state assignments for the analysis of promotions and competition. The Bronze notebook loads each source into its own Delta table and checks that every source row is accounted for after storage.

[Project repository](https://github.com/jaimemendezrt27/etl-databricks-project) · [Bronze notebook](./Bronze_Ingestion_01_12_26.ipynb)

## Source files

| Input | One row represents | Expected data rows | Source and usage information |
|---|---|---:|---|
| `train.csv` | One store on one date | 1,017,209 | [Rossmann Store Sales data](https://www.kaggle.com/competitions/rossmann-store-sales/data) · [Competition rules](https://www.kaggle.com/competitions/rossmann-store-sales/rules) |
| `store.csv` | One store and its attributes | 1,115 | Same Kaggle download and competition rules |
| `store_states.csv` | One store and its state code | 1,115 | [Community mapping published by entron](https://github.com/entron/entity-embedding-rossmann/blob/master/store_states.csv). Credit the source. The project proposal specifies no separate licence for this file. |

Source links checked on 5 December 2026. Download and unpack the files before uploading them. The notebook reads the three CSVs from a Databricks volume and requires no Kaggle credentials at runtime.

## First run in Databricks

1. Open the Bronze notebook in a Databricks workspace with Unity Catalog and Python compute. It uses PySpark, Delta and the Python standard library.
2. Run the configuration cell. `CATALOG` takes the active catalog, `TARGET_SCHEMA` defaults to `etl_project`, and `SOURCE_DIR` points to the source volume. The same cell defines the three output table names. Choose a project schema in which you can create and replace those tables.
3. Run the setup cell to create the schema and the managed volume `rossmann-store-sales` if needed. The catalog must already exist. For new objects, the account needs the relevant schema and volume creation privileges. For an existing setup, it needs access to the catalog and schema, read access to the volume, write access for the person uploading files, and permission to write the destination tables.
4. In Catalog Explorer, open the volume and upload the three CSVs directly into its root, using the filenames above. With the default schema and the catalog `workspace`, the path is `/Volumes/workspace/etl_project/rossmann-store-sales/`. If the files are already available elsewhere, point `SOURCE_DIR` to their actual directory before constructing the file paths.
5. Check the file listing and run the notebook from top to bottom. On subsequent runs with the same files in place, use **Run all**.

## Outputs and validation

The notebook reads source columns as strings, adds the source file, path, source system, ingestion timestamp and run ID, and retains the parser's corrupt-record field. Before writing, it reconciles the expected count, the CSV data lines and the parsed rows. After writing, it reads each Delta table back by name, displays its schema and five rows, and verifies the stored counts and traceability.

| Delta table | Stored rows in the verified run | Parser-flagged rows |
|---|---:|---:|
| `train_bronze` | 1,017,209 | 0 |
| `store_bronze` | 1,115 | 0 |
| `store_states_bronze` | 1,115 | 0 |

All three tables had `counts_match = true` and `traceability_ok = true`. All five metadata fields were populated and all stored rows belonged to the current run.

Each execution performs a full overwrite of the three named destination tables. With the same inputs the row counts should stay the same, while the ingestion timestamp and run ID change. The original CSVs remain in the volume. To inspect the execution evidence, open the executed IPYNB and check the final three-row summary.

## Contributions to Bronze

- Jaime Méndez Rodríguez de Tembleque implemented the source reads, initial count checks and Delta writes, and added checks on metadata, run IDs and parser-flagged records.
- Javier Martín San Antonio brought the source and stored counts together in the final reconciliation table, integrated the verification changes and checked the executed results.

[Git history](https://github.com/jaimemendezrt27/etl-databricks-project/commits/javier/)
