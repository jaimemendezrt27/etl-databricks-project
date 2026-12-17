# Rossmann Store Sales — ETL Group Project

Group 2 · CUNEF Universidad · Gregorio Pedro Atares, Javier Martín San Antonio and Jaime Méndez Rodríguez de Tembleque

Repository: https://github.com/jaimemendezrt27/etl-databricks-project

This project prepares daily sales, store characteristics and German state assignments for the analysis of promotions and competition. The Bronze notebook loads each source into its own Delta table and checks that every source row is accounted for after storage. The Silver notebook converts the Bronze fields to their business types, applies the quality rules and publishes three reusable Silver tables together with their quality evidence.


## Source files

| Input | One row represents | Expected data rows | Source and usage information |
|---|---|---:|---|
| `train.csv` | One store on one date | 1,017,209 | [Rossmann Store Sales data](https://www.kaggle.com/competitions/rossmann-store-sales/data) · [Competition rules](https://www.kaggle.com/competitions/rossmann-store-sales/rules) |
| `store.csv` | One store and its attributes | 1,115 | Same Kaggle download and competition rules |
| `store_states.csv` | One store and its state code | 1,115 | [Community mapping published by entron](https://github.com/entron/entity-embedding-rossmann). The project proposal specifies no separate licence for this file. |

 Source links last checked on 6th December 2026. Download and unpack the files before uploading them. The notebook reads the three CSVs from a Databricks volume and requires no Kaggle credentials at runtime.

## Order of execution

| Step | Notebook | Reads | Creates |
|---|---|---|---|
| 1 | Bronze notebook | The three CSVs in the volume | `train_bronze`, `store_bronze`, `store_states_bronze` |
| 2 | Silver notebook | The three Bronze tables | `train_silver`, `store_silver`, `store_states_silver`, `rossmann_silver_quarantine`, `rossmann_silver_warnings`, `rossmann_silver_quality` |
| 3 | Gold notebook | The three Silver tables | `dim_store`, `dim_date`, `fact_sales`, `promo_uplift_by_segment`, `sales_by_competition_distance`, `sales_around_competitor_opening` |

Silver must run after Bronze: it checks that the three Bronze tables belong to the same Bronze run before converting them.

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

Each full run of the Bronze notebook generates a new run ID and ingestion timestamp and replaces the three Bronze tables. The original CSV files remain in the volume. In the “Checking row counts after a second overwrite” section, we repeat the write within the same run and verify that each table still contains the expected number of rows.

## Silver run in Databricks

1. Run the Bronze notebook first, so the three Bronze tables exist and belong to one Bronze run.
2. Open the Silver notebook with the same compute. It uses PySpark, Delta and the Python standard library.
3. Run the configuration cell. `catalog` takes the active catalog, and `input_schema` and `output_schema` both default to `etl_project`. The same cell defines the six output table names. The account needs read access to the Bronze tables and permission to create, replace and drop tables in the output schema.
4. Run the notebook from top to bottom. The last cell prints `SILVER COMPLETE` with the Silver run ID once every check has passed. On subsequent runs, use **Run all**.

## Silver outputs and validation

The notebook profiles the Bronze data by checking field types, missing values, duplicate keys and code frequencies. It then converts the business fields to the types defined in the data dictionary and checks the sales calendar for missing store-days.

The notebook applies 33 quality rules covering parser failures, keys, dates, valid codes, competition and Promo2 fields, and the links between sales, stores and regional assignments. A row is accepted into Silver if it passes every blocking rule. If it fails one or more blocking rules, it is written to quarantine once, with all the reasons for rejection. Each warning is recorded separately, whether the row is accepted or quarantined.

After writing the six Delta tables, the notebook reads them back by name, displays their schemas and row counts, and previews up to five rows from each table. It also verifies that the keys in the three business tables are unique, that every sales record and regional assignment links to an accepted store, and that joining the tables preserves the number of store-days.

| Delta table | Stored rows in the verified run | One row represents |
|---|---:|---|
| `train_silver` | 1,017,209 | One store on one date |
| `store_silver` | 1,115 | One store and its attributes |
| `store_states_silver` | 1,115 | One store and its state code |
| `rossmann_silver_quarantine` | 0 | One rejected input row |
| `rossmann_silver_warnings` | 362 | One warning raised for one row |
| `rossmann_silver_quality` | 33 | One quality rule for one source |

Every Bronze row was accounted for as accepted or quarantined, and no row failed a blocking rule. Each key was unique, every sales record and state assignment matched an accepted store, and joining sales, stores and states preserved all 1,017,209 store-days. The coverage check found 33,121 missing store-days (180 stores without records from July to December 2014, and store 988 on 1 January 2013); Silver keeps these gaps and does not fill them.

Each execution builds a complete snapshot from the Bronze tables. Output tables are created on the first run and overwritten on later runs after checking that their schema matches. Temporary decision tables are created for each run and dropped at the end. With the same Bronze inputs the row counts and rule results should stay the same, while the Silver run ID and processing timestamp change. To repeat the whole pipeline, run Bronze and then Silver. To inspect the execution evidence, open the executed IPYNB and check the balance table, the rule metrics and the before-and-after summary of missing values.

## Gold run in Databricks

1. Run the Bronze and Silver notebooks first.
2. Open `03_Gold_Rossman` with the same compute and run it from top to bottom. The first cell checks that the three Silver tables have their verified row counts.
3. Each table is validated before it is saved; a failed check stops the notebook.

## Gold outputs and validation

| Delta table | Rows in the verified run | One row represents |
|---|---:|---|
| `dim_store` | 1,115 | One store and its attributes |
| `dim_date` | 942 | One calendar date |
| `fact_sales` | 1,017,209 | One store on one day |
| `promo_uplift_by_segment` | 160 | One store type × assortment × state segment, with or without promotion (BQ1) |
| `sales_by_competition_distance` | 1,115 | One store with its competition distance and sales (BQ2) |
| `sales_around_competitor_opening` | 180 | One store whose competitor opened during the data period (BQ2) |

`fact_sales` keeps every store-day of Silver; its total sales equal Silver and every key matches its dimension. The 54 open days with zero sales are marked with `is_suspicious_zero` and excluded from the BQ1 and BQ2 tables. BQ1 uses open days from Monday to Friday, because promotions never run at weekends; BQ2 uses every open day.

## Contributions to Bronze

- Jaime Méndez Rodríguez de Tembleque implemented the source reads, initial count checks and Delta writes, and added checks on metadata, run IDs and parser-flagged records.
- Javier Martín San Antonio brought the source and stored counts together in the final reconciliation table, integrated the verification changes and checked the executed results.
- Gregorio Pedro Atares added the rerun evidence with Delta history and the investigation of the saved tables without changes.

## Contributions to Silver

- Gregorio Pedro Atares: checked the expected counts of the plan against the original CSV files, wrote the summary of the five Silver decisions (section 11) and added a read-only check of open days with zero sales as input for Part 2.
- Javier Martín San Antonio: implemented most of the Silver notebook, including the type conversions, quality rules and verification of the saved tables.
- Jaime Méndez Rodríguez de Tembleque: wrote the Technical Report V1 and reviewed the Silver notebook.

## Contributions to Gold

- Gregorio Pedro Atares built, validated and saved `fact_sales` and the three tables that answer BQ1 and BQ2.
- Javier Martín San Antonio: [describe contribution]
- Jaime Méndez Rodríguez de Tembleque: [describe contribution]