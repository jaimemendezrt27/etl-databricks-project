# Rossmann Store Sales · ETL Group Project

Group 2 · CUNEF Universidad

Gregorio Pedro Atares, Javier Martín San Antonio and Jaime Méndez Rodríguez de Tembleque

[GitHub repository](https://github.com/jaimemendezrt27/etl-databricks-project)

The project describes weekday sales and customer activity by promotion status, store type, assortment and region. It also examines daily sales and sales per customer by competitor distance and before and after a reported opening. The reporting currency is left unspecified. The comparisons are descriptive.

## Source manifest

| CSV | Rows | Grain and key | Access and terms |
|---|---:|---|---|
| train.csv | 1,017,209 | Store-day, (Store, Date) | [Kaggle data](https://www.kaggle.com/competitions/rossmann-store-sales/data) under the [competition rules](https://www.kaggle.com/competitions/rossmann-store-sales/rules) |
| store.csv | 1,115 | Store profile, Store | Same download and rules |
| store_states.csv | 1,115 | Regional assignment, Store | [Community mapping credited to entron](https://github.com/entron/entity-embedding-rossmann) and [fast.ai archive](https://files.fast.ai/part2/lesson14/rossmann.tgz) identified in the proposal. No separate licence was recorded for the mapping. |

Source access was recorded on 6 December 2026. Use the original comma-separated files with headers. The archive, raw data and credentials are excluded from this repository.

### Why these three files?

The two questions require observed sales and customer counts. Only `train.csv` provides both, together with the day, opening status and daily promotion flag. We exclude the competition file `test.csv` because its header has neither `Sales` nor `Customers`.

- **BQ1 · Promotions.** We compare open weekdays with and without a daily promotion. The store profile adds `StoreType` and `Assortment`. The two Kaggle files have no regional label, so we add `State` from the community mapping. We keep `Promo2` for context. It describes a continuing programme and cannot identify the promotion status of a specific day.
- **BQ2 · Competition.** The store profile provides distance in metres and the reported opening month and year. We can link these to daily sales and customer counts to compare sales per day and per customer. A missing opening date excludes a store from the opening comparison only. Its observed sales remain available for other questions.

The two lookups each have one row per `Store`. Joining them to sales keeps all 1,017,209 unique `(Store, Date)` pairs. In the mapping, 22 stores have the quoted label `"HB,NI"`. Splitting it into two assignments would count those stores twice. We keep the label intact and make no separate geographic attribution for these stores.

Silver finds 33,121 missing store-days. We leave them absent because the file gives no evidence that the store was closed. By contrast, the 172,817 observed closed days stay in the data. A coverage gap affecting 180 stores in the second half of 2014 can change the mix of stores across periods.

## Environment and inputs

Use a Databricks Python notebook with PySpark, Spark SQL, Delta Lake and a Unity Catalog volume. The code uses the Python standard library, Spark functions including median and weekday, Delta history and time travel. No additional Python installation is needed on compatible Databricks compute. The user needs catalogue and schema access, read access to the source volume and inputs, permission to create and modify project tables, and ownership or suitable permissions to drop the temporary Silver tables. Creating a schema or volume and uploading files also require the relevant privileges.

1. Select the same active catalogue for all three notebooks. Bronze cell 3 defines TARGET_SCHEMA, SOURCE_DIR, filenames and output tables. The default source directory is `/Volumes/<catalog>/etl_project/rossmann-store-sales/`.
2. On a new installation run Bronze cells 3 and 4, then upload the three files to the volume root. Keep the exact names above. Cell 5 lists the files. If using another volume, update the directory and the setup cell. Use a project-only destination.
3. Set Silver input_schema and output_schema in cell 2. Gold cell 3 reads SCHEMA and writes ESQUEMA_GOLD. All default to etl_project. If a previous Gold prototype exists, set ESQUEMA_GOLD to a separate, existing writable schema before the initial build. Gold checks existing layouts before writing the corresponding tables.
4. Work with one writer. Never point a destination at an unrelated table. Freeze the CSVs throughout the pipeline and keep Silver fixed between the two Gold runs. If an intentional source or metric revision changes expected values, review the control counts and use a new Gold schema for the next baseline.

## Execution order and observed status

| Order | Notebook | What to check | Observed result |
|---|---|---|---|
| 1 | 01_Bronze_Ingestion.ipynb | Run all. Three count reconciliations, metadata, parser flags and second overwrite. | Passed, zero parser flags |
| 2 | 02_Silver_Rossmann.ipynb | Run all. One Bronze run, 33 rules, row balance, stored tables and final SILVER COMPLETE. | Passed, zero quarantined rows |
| 3 | 03_Gold_Rossman.ipynb | Run all. Check the three business tables and the three quality outputs before building six Gold tables. | Passed, six stored outputs |
| 4 | 03_Gold_Rossman.ipynb | Run all again without changing Silver. Verify GOLD COMPLETE and zero removed and added rows for every table. | Passed, identical contents |

Execution evidence in this package was produced locally from the original CSVs with Python 3.12, PySpark 3.5.5 and Delta Lake 3.2.1. The notebook outputs identify the local catalogue and file paths. The recorded run used local compute. For a Databricks run, export the notebooks with outputs included. A Git folder can omit cell outputs.

For an independent local run, start a Delta-enabled Spark session named spark and provide a notebook display function for Spark DataFrames. Set ROSSMANN_CSV_DIR to the local directory with the three CSV files. Without dbutils, Bronze uses the local directory and skips volume creation. Keep the same Spark catalogue across notebooks. The Databricks path uses dbutils automatically.

## Storage and recovery

### Why Delta preserves the Silver schema

Bronze retains `StateHoliday` as a string so that the code `0` can coexist with `a`, `b` and `c`. Silver converts `Store` to an integer, `Date` to a date and `Sales` to a long integer. Delta records those types in the table schema. This lets us compare dates and sum sales without guessing their types each time.

Silver section 9 serialises an actual row in memory as `1,2015-07-31,5263`. Both reads use the same CSV line.

| Field | Stored in Delta | CSV read as text | CSV with an explicit schema |
|---|---|---|---|
| Store | INT | STRING | INT |
| Date | DATE | STRING | DATE |
| Sales | BIGINT | STRING | BIGINT |

CSV exports would need a separate schema for each table, a shared date format and a convention for nulls. Every reader would have to apply them and decode lists of warnings and rejection reasons, for example from JSON. The notebook asserts that the typed CSV values match the original row. Delta also has a cost. Retaining transaction logs and older data files uses storage, and a reader needs Delta support to reconstruct the correct version.

### If the fifth Silver write fails

The three Bronze overwrites share one ingestion ID within a run. Silver checks that ID, stages the row decisions and checks all six destination schemas before writing. It publishes the sales, store and state tables first, followed by quarantine, warnings and rule results.

Delta commits each table separately. If the warnings write fails before commit, the first four tables can already contain the new run. Warnings retain the previous version or are absent on the first load. The final quality table has not been refreshed. The notebook stops and identifies the completed writes.

1. Withhold the entire Silver result from downstream analysis. Resolve the cause and keep the same verified Bronze inputs.
2. Run Silver from the start to rebuild all six tables. Appending would duplicate store-days.
3. Wait for `SILVER COMPLETE`. The notebook checks the stored types, counts, keys, joins, run IDs, processing time and rule version. It reconciles the empty quarantine by write status and row count. The temporary tables are removed after verification.

### Isolated recovery test

We tested the publication code locally on separate Delta tables with a small sample of business rows and the full quality results. We interrupted the run immediately before the warnings write. The three business tables advanced to version 1. The empty quarantine remained at version 0 after a successful overwrite. Warnings and quality still held the previous run.

This is why we check write completion and row balance for an empty quarantine. A table with no rows has no row-level run ID, and an empty overwrite can leave its version unchanged. The downstream checks rejected the older quality results. Rebuilding the six tables together restored a consistent run.

## Output tables

| Layer | Tables | Rows in the checked run |
|---|---|---|
| Bronze | train_bronze, store_bronze, store_states_bronze | 1,017,209 / 1,115 / 1,115 |
| Silver | train_silver, store_silver, store_states_silver | 1,017,209 / 1,115 / 1,115 |
| Silver evidence | rossmann_silver_quarantine, rossmann_silver_warnings, rossmann_silver_quality | 0 / 362 / 33 |
| Gold dimensions and fact | dim_store, dim_date, fact_sales | 1,115 / 942 / 1,017,209 |
| Gold BQ1 | promo_uplift_by_segment | 160 rows, 80 segments with two flags |
| Gold BQ2 | sales_by_competition_distance | 1,115 stores |
| Gold BQ2 | sales_around_competitor_opening | 180 matched stores from 188 openings in the study period |

Gold checks that the business tables, warnings and quality results share a run, reconciles the warning count and checks the empty quarantine before the first write. It also checks the six input versions at the end. The fact includes every observation, including closed days. Silver leaves 33,121 missing store-days absent. Gold flags 54 open zero-sales days. BQ1 uses 696,693 open weekdays with positive sales and a sensitivity analysis including the 48 weekday zeros. BQ2 uses 844,338 open positive-sales days including weekends. The month of a competitor opening is excluded from paired estimates. Percentage columns use 100 × (ratio − 1). Combine segments using totals and counts, never by averaging their percentages.

Cells 48–51 verify the six stored schemas, counts and keys and independently recompute the three reporting tables directly from Silver. Cells 53–60 give the business results. Cell 63 compares the current and previous Delta versions with EXCEPT ALL in both directions. The first run in an empty schema prints GOLD BASELINE COMPLETE. Discard partial results if a check fails. Diagnose the inputs, rerun the affected stage and all subsequent stages, then check the repeat comparison. Writes are atomic per table. Do not use partial output sets.

## Silver data dictionary

Silver section 1 defines the 21 source fields and one derived field. Section 6 checks the documented rule names and severities against the 33 controls. Section 9 checks the stored types. Appendix A of the report uses the same identifiers, and Appendix B gives the checked and failed counts.

A **blocking rule** sends the row to quarantine once with all its reasons. A **warning** records one event and preserves usable values. A dash means no field-specific rule at that severity. The blocking `parser` rule applies to every source row. Duplicate keys block every copy. Required values must be present. We trim strings and treat blanks as null before converting types.

For example, `sales` rejects a missing, non-integer, overflowing or negative amount. A zero is valid. The 54 open days with zero sales remain in Silver and are examined separately. Positive sales with zero customers would trigger a warning. Section 6 tests ten synthetic cases, including zero, a fraction, blank text, the upper limit of BIGINT and an overflow. All ten returned the expected decision and rule codes. They are excluded from the project tables and quality metrics.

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

In this extract the 362 warning events concern 359 stores. Three missing distances overlap with missing dates. No row failed a blocking rule.

## Changes since Part 1

- The source assessment identifies the fields behind each question and explains how calendar gaps and the regional mapping affect comparisons.
- Silver links field domains to named checks and verifies the stored types. It also demonstrates how to reconstruct a typed row from CSV and checks the six destination schemas up front.
- Gold verifies the Silver quality results, builds the star and the three reporting tables, checks their contents independently in SQL and compares two complete builds.
- The analysis measures the sensitivity to zero-sales days, calendar coverage and alternative opening windows. The report covers limitations, performance and AI use across both parts.

## Contributions and provenance

| Member | Part 1 | Part 2 responsibilities and evidence |
|---|---|---|
| Jaime Méndez Rodríguez de Tembleque | Source reads, checks and Delta writes, V1 report and Silver review | Silver setup in Gold, key analysis, store and date dimensions and narrative revisions. See [PR 20](https://github.com/jaimemendezrt27/etl-databricks-project/pull/20), [PR 21](https://github.com/jaimemendezrt27/etl-databricks-project/pull/21) and [PR 23](https://github.com/jaimemendezrt27/etl-databricks-project/pull/23). |
| Gregorio Pedro Atares | Bronze rerun checks, source cross-checks, Silver decisions and zero-sales diagnostic | Fact table, reporting tables for both questions and initial Gold documentation. See [PR 22](https://github.com/jaimemendezrt27/etl-databricks-project/pull/22). |
| Javier Martín San Antonio | Bronze reconciliation, Silver conversions, quality checks and persisted verification | Source selection and field documentation, Silver publication checks, Gold validation, repeatability and sensitivity analysis, with AI assistance described in the report. |

The Gold implementation combines the store and date dimensions with the fact and reporting work from [PR 22](https://github.com/jaimemendezrt27/etl-databricks-project/pull/22). The technical report records AI use across both parts.
