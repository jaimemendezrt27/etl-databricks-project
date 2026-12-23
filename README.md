# Rossmann Store Sales · ETL Group Project

Group 2 · CUNEF Universidad

Gregorio Pedro Atares, Javier Martín San Antonio and Jaime Méndez Rodríguez de Tembleque

[GitHub repository](https://github.com/jaimemendezrt27/etl-databricks-project)

We follow 1,115 stores from 1 January 2013 to 31 July 2015. The analysis asks how sales and customer counts vary on promotion days and how sales per day and per customer vary with competition. All comparisons are descriptive. Amounts use the source units.

## How to run the project

Use Databricks with Python, PySpark, Spark SQL, Delta Lake and a Unity Catalog volume. The runtime must support `median`, `weekday`, Delta history and time travel. No extra Python packages are needed on compatible compute.

Use one catalogue and one writer. You need permission to use the catalogue and schemas, read the source files and tables, create and modify project tables and drop the temporary Silver tables. Initial setup also requires schema and volume creation rights if they do not exist, plus write access to upload the files.

| Order | Notebook and configuration | What the run does | Check before continuing |
|---|---|---|---|
| 1 | [Bronze](01_Bronze_Ingestion.ipynb) · cell 3 sets `TARGET_SCHEMA`, `SOURCE_DIR`, `TRAIN_TABLE`, `STORE_TABLE` and `STATES_TABLE`. | Read the CSV fields as text, attach file and run metadata and overwrite three Delta tables twice. | Cells 18–20 reconcile counts and show parser flags, traceability and the second write. |
| 2 | [Silver](02_Silver_Rossmann.ipynb) · cell 2 sets `input_schema`, `output_schema`, `inputs` and `outputs`. | Convert types, check keys and domains, separate rejected records from warnings and verify the six stored outputs. | The final cell prints `SILVER COMPLETE` and the run ID. |
| 3 | [Gold](03_Gold_Rossman.ipynb) · cell 3 sets `SCHEMA`, `ESQUEMA_GOLD` and the input and output table names. | Check all six Silver inputs, join the dimensions to daily sales, build three reports and independently recalculate them in SQL. | Cells 48–51 show the stored tables and differences. In a new schema, cell 63 prints `GOLD BASELINE COMPLETE`. |
| 4 | Run **Gold only** again. | Compare the six previous and current Delta versions using `EXCEPT ALL` in both directions. | Check that cell 3 shows the same Silver versions on both runs. Cell 63 must show zero added and removed rows for every table and `GOLD COMPLETE`. |

On first use, run Bronze cells 3–4, upload the three files to `/Volumes/<catalog>/etl_project/rossmann-store-sales/` and check the listing in cell 5. Then use **Run all** in the order above. If you change the volume, update the setup cell too. All schemas default to `etl_project`. For an incompatible Gold prototype, select a fresh, writable schema that already exists.

**Execution evidence.** The full sequence passed locally with Python 3.12, PySpark 3.5.5 and Delta Lake 3.2.1. All three SQL comparisons and all six repeat comparisons returned zero differences. Gold also returned `GOLD COMPLETE` on the second Databricks run. Section 6 of the report shows the final cell. Git tracks notebook source. For submission, keep the executed notebooks with outputs, this README and the final PDF. In Databricks, export each IPython notebook with **Include outputs** before updating the Git folder.

For a local check, provide a Delta-enabled session named `spark`, a DataFrame `display` function and a shared catalogue across notebooks. Set `ROSSMANN_CSV_DIR` to the input directory. Without `dbutils`, Bronze skips volume creation.

## Source manifest

| CSV | Rows | Grain and key | Access and terms |
|---|---:|---|---|
| train.csv | 1,017,209 | Store-day, (Store, Date) | [Kaggle data](https://www.kaggle.com/competitions/rossmann-store-sales/data) under the [competition rules](https://www.kaggle.com/competitions/rossmann-store-sales/rules) |
| store.csv | 1,115 | Store profile, Store | Same download and rules |
| store_states.csv | 1,115 | Regional assignment, Store | [Community mapping credited to entron](https://github.com/entron/entity-embedding-rossmann) and [fast.ai archive](https://files.fast.ai/part2/lesson14/rossmann.tgz) identified in the proposal. No separate licence was recorded for the mapping. |

Source access was recorded on 6 December 2026. Use the original comma-separated files with headers. The archive, raw data and credentials are excluded from this repository.

We use `train.csv` for observed sales, customers, opening status and daily promotions. The competition's `test.csv` lacks the two outcomes. We join `store.csv` on `Store` for store type, assortment, competitor distance and reported opening month. Only the regional mapping supplies `State`. Keeping the quoted value `"HB,NI"` as one label avoids duplicating 22 stores.

## What the tables contain

| Layer | Tables | Rows in the checked run |
|---|---|---|
| Bronze | train_bronze, store_bronze, store_states_bronze | 1,017,209 / 1,115 / 1,115 |
| Silver | train_silver, store_silver, store_states_silver | 1,017,209 / 1,115 / 1,115 |
| Silver evidence | rossmann_silver_quarantine, rossmann_silver_warnings, rossmann_silver_quality | 0 / 362 / 33 |
| Gold dimensions and fact | dim_store, dim_date, fact_sales | 1,115 / 942 / 1,017,209 |
| Gold BQ1 | promo_uplift_by_segment | 160 rows, 80 segments with two flags |
| Gold BQ2 | sales_by_competition_distance | 1,115 stores |
| Gold BQ2 | sales_around_competitor_opening | 180 matched stores from 188 openings in the study period |

The two lookups preserve all 1,017,209 unique store-days. We retain 172,817 recorded closures and leave 33,121 absent store-days unfilled. Almost all gaps affect 180 stores in the second half of 2014. Treating them as closures would invent observations.

### Results and limits

- **Promotions.** We divide sales and customers by eligible store-days within each daily `Promo` group. Across 696,693 open weekdays with positive sales, average sales were 38.795% higher and customer counts 19.772% higher on promotion days. Including all 48 open weekdays with zero sales gives 38.799% and 19.776%. Gold cells 53–55 also compare store types, assortments, states and equally weighted store-weekdays.
- **Competition.** We include weekends among the 844,338 open days with positive sales. Stores with a competitor under 1 km away had higher sales per day and lower sales per customer than stores 5 to under 20 km away. We exclude the opening month and calculate changes within each store. Across 180 matched stores, the median changes were −0.60% and +2.31% respectively. For the same 145 stores with complete windows, the sales-per-customer median changes from +2.22% using all available months to −0.69% using three months on each side. Gold cells 58–61 show why the time window matters.

We pool totals before dividing for segment and distance comparisons. For the opening comparison each store has equal weight. Seasonality, location and promotion timing can influence these differences.

## Loading, storage and recovery

We use ELT because loading the source text before conversion lets us replay Silver rules. In ETL, those transformations would precede the target load. The star supports OLAP through historical comparisons across dates and stores. An OLTP system would record individual purchases, which these daily sources cannot reconstruct.

The historical files are complete extracts. We refresh on demand with full overwrites. Appending the same files would duplicate observations. Freeze all inputs during a run. For a revised extract, review the reference counts and create a fresh Gold baseline.

Delta preserves `Store` as INT, `Date` as DATE and `Sales` as BIGINT. A CSV round trip needs an explicit schema, date and null conventions and a way to encode arrays. Silver section 9 demonstrates both reads. Delta readers need compatible software, and retaining old versions costs storage.

A commit covers one table. If the fifth Silver write fails before commit, the first four tables may be current while warnings and quality results remain old or absent. Stop downstream use, fix the cause and rerun Silver from the same verified Bronze inputs. Wait for all six checks before rebuilding Gold. An empty quarantine has no row-level run ID, so Silver checks write completion and row balance. The report documents an isolated recovery test.

## Silver data dictionary

Silver section 1 and Appendix A define the 21 source fields and one derived field. Section 6 checks the rule identifiers and severities. Appendix B reports all 33 checks. A blocking failure sends a row to quarantine once with every reason. Warnings retain usable values. The 362 warning events concern 359 stores because three missing distances overlap with missing dates.

For example, `sales` requires `Sales` to be a non-negative integer within BIGINT range. Ten boundary tests cover zero, fractions, blanks and overflow. All 54 open days with zero sales remain in the fact table.

<details>
<summary>Field types, allowed values, validation rules and audit fields</summary>

We trim text and treat blanks as null. Required fields must be present. The blocking `parser` rule applies to every source row. Duplicate keys block all copies. A dash means no field-specific rule of that severity.

### `train_silver`

| Field and type | Allowed values | How we check it | Blocking rules | Warnings |
|---|---|---|---|---|
| `Store` · INT | Positive integer (1 to 2,147,483,647) | Positive ID, unique with Date, accepted parent | `store_id`, `duplicate_key`, `store_fk` | — |
| `Date` · DATE | 2013-01-01 to 2015-07-31 inclusive | Check yyyy-MM-dd, safe date conversion, period and uniqueness of (Store, Date). | `date`, `duplicate_key` | — |
| `DayOfWeek` · INT | 1 to 7, Monday to Sunday | Recalculate weekday from each readable Date and compare | `weekday` | — |
| `Sales` · BIGINT | Non-negative integer (0 to 9,223,372,036,854,775,807) | Signed digits and safe BIGINT conversion. Check sign, closed-day activity and zero customers with positive sales. | `sales` | `closed_activity`, `sales_without_customers` |
| `Customers` · INT | Non-negative integer (0 to 2,147,483,647) | Check integer conversion and range, closed-day activity and zero customers with positive sales. | `customers` | `closed_activity`, `sales_without_customers` |
| `Open` · INT | 0 closed, 1 open | Check membership. Flag sales or customers on a closed day. | `domain_Open` | `closed_activity` |
| `Promo` · INT | 0 no daily promotion, 1 promotion | Check membership after integer conversion. This is the daily promotion flag. | `domain_Promo` | — |
| `StateHoliday` · STRING | 0 none, a public, b Easter, c Christmas | Lowercase and check membership | `holiday` | — |
| `SchoolHoliday` · INT | 0 no school holiday, 1 affected | Check membership after integer conversion | `domain_SchoolHoliday` | — |

### `store_silver`

| Field and type | Allowed values | How we check it | Blocking rules | Warnings |
|---|---|---|---|---|
| `Store` · INT | Positive integer (1 to 2,147,483,647) | Check positivity and uniqueness. Flag missing usable region | `store_id`, `duplicate_key` | `missing_region` |
| `StoreType` · STRING | a, b, c or d | Lowercase and check membership | `store_type` | — |
| `Assortment` · STRING | a basic, b extra, c extended | Lowercase and check membership | `assortment` | — |
| `CompetitionDistance` · BIGINT | Whole metres from 0 to 9,223,372,036,854,775,807 or NULL | Check parse and sign. Missing or unusable distance stays NULL | — | `distance_unknown`, `competition_field_invalid` |
| `CompetitionOpenSinceMonth` · INT | 1 to 12 or NULL | Validate 1 to 12, flag an incomplete pair and compare year and month with July 2015. | — | `competition_date_unknown`, `competition_field_invalid`, `future_competitor` |
| `CompetitionOpenSinceYear` · INT | 1000 to 9999 or NULL | Validate range. Keep and flag 1900 and 1961. Check pair and compare with July 2015. | — | `competition_date_unknown`, `competition_field_invalid`, `historic_year_review`, `future_competitor` |
| `Promo2` · INT | 0 inactive, 1 active | Check membership. Test three dependent fields according to this flag | `promo2` | `promo2_incomplete`, `promo2_inactive_details` |
| `Promo2SinceWeek` · INT | If active, ISO week 1 to 52, or 53 in a 53-week year. If inactive, NULL | Check 1 to 53 and final ISO week of valid year via 28 December | — | `promo2_incomplete`, `promo2_inactive_details` |
| `Promo2SinceYear` · INT | If active, integer from 1000 to 9999. If inactive, NULL | Check range and participation | — | `promo2_incomplete`, `promo2_inactive_details` |
| `PromoInterval` · STRING | If active, Jan,Apr,Jul,Oct / Feb,May,Aug,Nov / Mar,Jun,Sept,Dec. If inactive, NULL | Trim around commas and match exact list for participants. Otherwise NULL | — | `promo2_incomplete`, `promo2_inactive_details` |
| `CompetitionOpenMonth` · DATE | First day of a usable month and year, else NULL | Rebuild from the cleaned month and year after saving. Stop if the null-safe comparison fails. The warnings describe the input pair. | — | `competition_date_unknown`, `future_competitor` |

### `store_states_silver`

| Field and type | Allowed values | How we check it | Blocking rules | Warnings |
|---|---|---|---|---|
| `Store` · INT | Positive integer (1 to 2,147,483,647) | Check positivity, uniqueness and accepted store | `store_id`, `duplicate_key`, `store_fk` | — |
| `State` · STRING | BW, BY, BE, BB, HB, HH, HE, MV, NI, NW, RP, SL, SN, ST, SH, TH or the single label "HB,NI" | Uppercase, normalise commas and check membership. Preserve HB,NI as one value | `state_code` | — |

Promo2 details are expected only for participants. Incomplete details raise a warning. A usable component can still be retained. The derived `CompetitionOpenMonth` is the first day of a month used for comparison. The actual opening day is unknown.

### Audit fields

| Fields | Meaning and control |
|---|---|
| `_source_file`, `_source_path`, `_source_system` | Non-null source strings checked in Bronze. |
| `_ingested_at`, `_ingestion_run_id` | Non-null timestamp and string. The three Bronze inputs must share one ID. |
| `_corrupt_record` | The parser leaves this null on a clean read. A populated value fails the row-level `parser` check. |
| `silver_run_id`, `silver_processed_at`, `rule_version` | Generated ID, timestamp and version checked against the current run on every saved row. |
| `warning_codes` | Array of warning identifiers on accepted rows, empty when none apply. Silver checks the array type and reconciles event counts with the quality table. |

</details>

## Changes since Part 1

- Linked the three sources to the business questions and the field domains to named quality rules. Added boundary tests, stored-type checks and a CSV comparison.
- Added the Gold star and reporting tables, independent SQL checks and a second build to test repeatability.
- Tested the sensitivity of the conclusions to zero sales, missing periods and opening windows. The final report covers the design, recovery test, limitations and AI use across both parts.

## Contributions and provenance

| Member | Part 1 | Part 2 responsibilities and evidence |
|---|---|---|
| Jaime Méndez Rodríguez de Tembleque | Source reads, checks and Delta writes, V1 report and Silver review | Silver setup in Gold, key analysis, store and date dimensions and narrative revisions. See [PR 20](https://github.com/jaimemendezrt27/etl-databricks-project/pull/20), [PR 21](https://github.com/jaimemendezrt27/etl-databricks-project/pull/21) and [PR 23](https://github.com/jaimemendezrt27/etl-databricks-project/pull/23). |
| Gregorio Pedro Atares | Bronze rerun checks, source cross-checks, Silver decisions and zero-sales diagnostic | Fact table, reporting tables for both questions and initial Gold documentation. See [PR 22](https://github.com/jaimemendezrt27/etl-databricks-project/pull/22). |
| Javier Martín San Antonio | Bronze reconciliation, Silver conversions, quality checks and persisted verification | Source selection and data dictionary refinement, Silver quality checks and recovery testing, integration of Gold fact and dimension tables, independent SQL validation of business metrics, repeatability checks using Delta version history, sensitivity analysis for both business questions and final README documentation. See [PR 24](https://github.com/jaimemendezrt27/etl-databricks-project/pull/24). |
