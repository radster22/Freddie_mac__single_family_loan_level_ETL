# Freddie Mac Single Family Loan Level ETL

This project builds a local Spark ETL pipeline for Freddie Mac single family loan-level text files. The pipeline organizes raw files, converts them into Parquet, extracts pipe-delimited values into structured columns, maps the useful performance fields, cleans the gold layer, optimizes the final Parquet layout, and loads the final output into Snowflake.

The project is intended to run inside Docker through VS Code Dev Containers so Spark, Java, Python, and the project files are all available in a consistent Linux container environment.

## Architecture

```text
data/raw/*.txt
    |
    | extract/bronze/raw_file_formatting.py
    v
data/raw/loan_level/
data/raw/aggregate/
data/raw/eu_format/
data/raw/hierarchical_sc/
data/raw/unknown/
    |
    | extract/bronze/raw_data_conversion.py
    v
data/categorized/<category>/
    |
    | extract/silver/value_extraction_from_raw.py
    v
data/silver/categorized_values/<category>/
    |
    | extract/silver/data_mapping.py
    v
data/gold/unified_performance_data/
    |
    | transform/gold/data_transformation.py
    v
data/gold/cleaned_performance_data/
    |
    | transform/gold/data_optimization.py
    v
data/gold/final_performance_data/
    |
    | load/snowflake_load.py
    v
Snowflake MORTGAGE_DB.GOLD_LAYER.Financial_performance_table
```

## Docker Setup

The Docker image uses:

- `python:3.12-slim-bookworm`
- OpenJDK 17 for Spark
- Python dependencies installed during image build
- `/app` as the working directory
- `tail -f /dev/null` as the default command so the container stays alive for VS Code access

The Compose service is named `etl_pipeline` and creates a container named `afe_mortgage_pipeline`. The repo is mounted into the container at `/app`, and Spark UI port `4040` is exposed for job inspection.

## Build And Start The Container

From the repository root, run:

```powershell
docker compose build
docker compose up -d
```

Check that the container is running:

```powershell
docker ps
```

You should see `afe_mortgage_pipeline`.

## Open The Project In The Docker Container

In VS Code:

1. Press `Ctrl+Shift+P`.
2. Search for `Dev Containers: Attach to Running Container`.
3. Select `afe_mortgage_pipeline`.
4. After the new VS Code window opens, open the folder `/app`.
5. Open a terminal inside that VS Code window.

All pipeline commands below should be run from inside the container terminal at `/app`.

```bash
pwd
```

Expected location:

```text
/app
```

## Environment Variables

The container loads `.env` through Docker Compose. The Spark scripts and Snowflake load expect values such as:

```text
SPARK_DRIVER_MEMORY
SPARK_EXECUTOR_MEMORY
SNOWFLAKE_ACCOUNT
SNOWFLAKE_USER
SNOWFLAKE_ROLE
SNOWFLAKE_WAREHOUSE
```

The Snowflake loader also expects a private key at:

```text
/app/rsa_key.p8
```

## Run The Pipeline

### 1. Organize Raw Files

```bash
python extract/bronze/raw_file_formatting.py
```

This script scans `data/raw/*.txt` and moves files into raw subfolders based on filename patterns:

- `agg_zipcode` files go to `data/raw/aggregate/`
- `lld_eu` files go to `data/raw/eu_format/`
- `SC` files go to `data/raw/hierarchical_sc/`
- `DNA`, `HQA`, `SPH`, `SPL`, `HRP`, `SPI`, and `AFH` files go to `data/raw/loan_level/`
- unmatched files go to `data/raw/unknown/`

### 2. Categorize Loan-Level Raw Files

```bash
python extract/bronze/raw_data_conversion.py
```

This reads loan-level `.txt` files as raw text, captures the source filename, extracts the loan category from the filename, and writes category-specific Parquet output.

Categories:

```text
DNA, HQA, SPH, SPL, HRP, SPI, AFH
```

Output:

```text
data/categorized/<category>/
```

### 3. Convert Raw Text To Bronze Parquet

```bash
python extract/bronze/text_to_parquet.py
```

This reads pipe-delimited text files from the raw loan-level input path and writes Parquet output. The script disables schema inference so all raw fields are preserved as strings before later mapping and casting.

Default paths:

```text
Input:  data/raw/loan_level/
Output: data/processed/
```

### 4. Extract Silver Columns

```bash
python extract/silver/value_extraction_from_raw.py
```

This reads category-level bronze Parquet data, splits the raw `value` column on the pipe delimiter, calculates the maximum number of fields per category, and expands the row into `col_1`, `col_2`, `col_3`, and so on.

Output:

```text
data/silver/categorized_values/<category>/
```

### 5. Create Unified Gold Layer

```bash
python extract/silver/data_mapping.py
```

This maps selected Freddie Mac CRT fields into named business columns and casts them with `try_cast`.

Important mapped fields include:

- `reporting_period`
- `deal_id`
- `loan_id`
- `orig_loan_term`
- `current_interest_rate`
- `original_upb`
- `current_actual_upb`
- `borrower_credit_score`
- `original_ltv`
- `original_cltv`
- `original_dti`
- `servicer_name`
- `loan_age`
- `remaining_months_to_maturity`
- `actual_loss_amount`
- `modification_flag`
- `prepayment_flag`

Output:

```text
data/gold/unified_performance_data/
```

The output is partitioned by `category`.

### 6. Clean Gold Data

```bash
python transform/gold/data_transformation.py
```

This keeps only the final selected columns and applies data quality filters:

- borrower credit score between `300` and `850`
- original DTI between `0` and `65`
- original LTV between `6` and `105`
- original CLTV greater than or equal to original LTV
- original CLTV between `6` and `200`
- loan age greater than or equal to `0`
- blank `modification_flag` values replaced with `N`

Output:

```text
data/gold/cleaned_performance_data/
```

### 7. Optimize Final Gold Output

```bash
python transform/gold/data_optimization.py
```

This reads the cleaned gold layer and writes the final performance dataset partitioned by `reporting_period`.

Output:

```text
data/gold/final_performance_data/
```

### 8. Load Final Data Into Snowflake

```bash
python load/snowflake_load.py
```

The loader:

1. Connects to Snowflake using environment variables and key-based authentication.
2. Finds every Parquet file under `/app/data/gold/final_performance_data/`.
3. Uploads the files to the Snowflake stage `Performance_GOLD_STAGE` with `PUT`.
4. Loads into `Financial_performance_table` with `COPY INTO`.
5. Uses `MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE` so Parquet columns line up with Snowflake table columns by name.

Target:

```text
Database: MORTGAGE_DB
Schema:   GOLD_LAYER
Table:    Financial_performance_table
```

## Validation Scripts And Notebooks

The repository includes validation scripts and notebooks for checking intermediate layers:

- `extract/bronze/testing.py` checks categorized raw Parquet outputs.
- `extract/silver/testing.py` checks silver category outputs and column counts.
- `transform/gold/test_silver.ipynb` explores candidate silver columns.
- `transform/gold/test_gold.ipynb` validates mapped gold columns and data quality.
- `transform/gold/data_transformation.ipynb` mirrors the gold cleaning logic interactively.
- `transform/gold/data_optimization.ipynb` documents Spark optimization experiments.

Run Python validation scripts from `/app`:

```bash
python extract/silver/testing.py
```

For notebooks, attach VS Code to the container, open the notebook, and use the container Python environment as the kernel.

## Spark Optimizations Used

This pipeline is built around Spark operations that reduce unnecessary data movement, reduce repeated parsing work, and make downstream reads cheaper.

### Parquet Instead Of Text For Intermediate Layers

Raw Freddie Mac files arrive as text, but the pipeline writes bronze, silver, cleaned gold, and final gold outputs as Parquet.

Why this matters:

- Parquet is columnar, so Spark can read only the columns needed by a query.
- Parquet stores schema and type information, which avoids repeatedly parsing raw text.
- Parquet supports compression, reducing disk I/O.
- Parquet works well with Spark predicate pushdown and partition pruning.

This is why the pipeline converts raw text into Parquet early and keeps every later layer in Parquet.

### Column Pruning With `select`

The gold cleaning script selects only the required business columns before applying final filters.

```python
cleaned_df = df.select(
    "category",
    "reporting_period",
    "deal_id",
    "loan_id",
    ...
)
```

Why this matters:

- Spark does not need to carry unused columns through the rest of the plan.
- With Parquet, Spark can skip reading unneeded column chunks from disk.
- Narrower rows reduce memory pressure during filtering, writing, and later loading.

This is especially important for loan-level data because raw silver rows can contain many extracted `col_*` fields that are not needed in the final fact table.

### Predicate Pushdown With `filter`

The gold transformation applies quality filters on numeric fields such as credit score, DTI, LTV, CLTV, and loan age.

```python
cleaned_df = cleaned_df.filter(
    (df.borrower_credit_score.between(300, 850)) &
    (df.original_dti.between(0, 65)) &
    ...
)
```

Why this matters:

- Filters reduce row count before final writes and Snowflake loading.
- When reading Parquet, Spark can sometimes push predicates down to the Parquet scan.
- Less data moves through the DAG after invalid rows are removed.

Filtering is a narrow transformation, which means Spark can apply it partition-by-partition without a shuffle.

### Avoiding Unnecessary Shuffles

The project explicitly avoids using `repartition(n)` in the cleaning path unless a shuffle is worth the cost.

Why this matters:

- `repartition` is a wide transformation.
- Wide transformations move data across executors.
- Shuffles require serialization, disk spill handling, network transfer, sorting or hashing, and task coordination.
- Shuffles are usually the highest-cost part of Spark jobs.

The pipeline favors narrow transformations where possible:

- `select`
- `filter`
- `withColumn`
- `drop`
- `union`
- `coalesce`

These operations can usually run within existing partitions without forcing a full data exchange.

### `coalesce(10)` For Output File Control

The cleaning step writes:

```python
cleaned_df.coalesce(10).write.mode("overwrite").parquet(output_path)
```

Why this matters:

- `coalesce` reduces the number of partitions without a full shuffle.
- It helps control the number of output Parquet files.
- Fewer, larger files reduce small-file overhead for later Spark reads and Snowflake staging.

This is different from `repartition`. `repartition` redistributes data evenly but causes a shuffle. `coalesce` is cheaper because it collapses existing partitions and avoids full redistribution. The tradeoff is that `coalesce` may produce less evenly sized output files, so it is best when the goal is reducing file count without needing perfect balance.

### Partitioned Gold Output By `category`

The unified gold layer is written with:

```python
unified_df.write.mode("overwrite").partitionBy("category").parquet(output_path)
```

Why this matters:

- Spark writes folder partitions like `category=DNA`, `category=HQA`, and so on.
- Queries that filter by category can skip unrelated folders.
- Category partitioning makes validation and debugging easier because each category can be inspected separately.

This optimization is most useful when queries commonly read one or a few categories instead of the full dataset.

### Final Partitioning By `reporting_period`

The final optimized layer is written with:

```python
df.write.mode("overwrite").partitionBy("reporting_period").parquet(output_path)
```

Why this matters:

- Mortgage performance data is naturally time based.
- Most analysis is likely to filter by monthly reporting period.
- Partitioning by `reporting_period` allows Spark to skip all months that are not needed.
- Snowflake staging also receives files grouped by reporting period folders, making the final output easier to inspect.

Partitioning should be chosen carefully. A good partition column has common filter usage and controlled cardinality. `reporting_period` is a strong choice because it is frequently used and monthly cardinality is manageable.

### Adaptive Query Execution

The optimization script enables:

```python
.config("spark.sql.adaptive.enabled", "true")
```

Adaptive Query Execution lets Spark adjust the physical plan at runtime after it sees real data sizes.

AQE can help with:

- coalescing small shuffle partitions
- changing join strategies when one side is smaller than expected
- reducing skew problems when some partitions are much larger than others

AQE is especially useful when data sizes are not perfectly known ahead of time, which is common in raw file ETL.

### Shuffle Partition Tuning

The optimization script sets:

```python
.config("spark.sql.shuffle.partitions", "8")
```

Spark's default shuffle partition count is often too high for a local Docker workflow. Setting it lower reduces overhead for local development and medium-sized jobs.

Why this matters:

- Too many shuffle partitions create too many tiny tasks and files.
- Too few shuffle partitions can make each task too large.
- A tuned value helps balance task overhead and memory pressure.

The current setting of `8` is a local-development optimization. For a larger Spark cluster, this should be retuned based on data size, executor count, and Spark UI metrics.

### Driver And Executor Memory Settings

Several scripts configure Spark memory through `.env` or fixed values:

```python
.config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY"))
.config("spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY"))
```

The optimization script uses:

```python
.config("spark.executor.memory", "2g")
.config("spark.driver.memory", "2g")
```

Why this matters:

- Executor memory controls how much data each Spark executor can process before spilling.
- Driver memory matters for query planning, metadata, actions such as `collect`, and local orchestration.
- More memory can reduce spills, but it does not fix bad shuffle patterns.

The code comments correctly call out that driver memory is most relevant when actions or shuffle-heavy operations require coordination or materialized results.

### Dynamic Resource Allocation

The optimization script enables:

```python
.config("spark.dynamicAllocation.enabled", "true")
.config("spark.shuffle.service.enabled", "true")
.config("spark.dynamicAllocation.minExecutors", "2")
.config("spark.dynamicAllocation.initialExecutors", "4")
.config("spark.dynamicAllocation.maxExecutors", "10")
```

Dynamic allocation allows Spark to change the number of executors based on workload.

Why this matters:

- More executors can be used during heavy stages.
- Idle executors can be released when less parallelism is needed.
- It helps balance resource usage across different ETL stages.

In a single Docker container, the practical benefit depends on how Spark is running locally. This configuration is still useful documentation for cluster-style execution and can carry forward if the pipeline moves to a real Spark cluster.

### Broadcast Join Optimization

The optimization notebook demonstrates using:

```python
from pyspark.sql.functions import broadcast

df_transactions.join(
    broadcast(df_countries),
    df_transactions.country_code == df_countries.country_code,
    "inner"
)
```

Why this matters:

- Normal joins are wide transformations and usually cause shuffles.
- Broadcast joins send a small dimension table to every executor.
- Each executor joins locally against its own partition of the large table.
- This avoids shuffling the large fact table.

The current production pipeline does not rely heavily on joins, but the notebook documents the correct strategy if lookup or dimension joins are added later.

### Cache And Persist Guidance

The optimization notebook also documents:

```python
df_cached = spark.read.parquet(input_path).cache()
df_persisted = spark.read.parquet(input_path).persist(StorageLevel.MEMORY_AND_DISK)
```

Why this matters:

- Spark transformations are lazy.
- Without caching, repeated actions can recompute the same upstream plan.
- `cache()` stores reused data in memory.
- `persist(StorageLevel.MEMORY_AND_DISK)` allows Spark to spill cached data to disk instead of recomputing everything.

Use caching only when the same DataFrame is reused multiple times. Avoid caching one-time transformations because it can waste memory.

### Bulk Snowflake Loading

The load step does not insert rows one at a time. It stages Parquet files and uses `COPY INTO`.

Why this matters:

- Bulk loading is much faster than row-by-row inserts.
- Parquet preserves column names and types better than raw CSV.
- `MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE` reduces sensitivity to column order.
- Snowflake can parallelize loading staged files.

This is the right pattern for loading tens of millions of records.

## Monitoring Spark

While a Spark job is running, open:

```text
http://localhost:4040
```

Use the Spark UI to inspect:

- stages
- tasks
- shuffle reads and writes
- skewed partitions
- spill to memory or disk
- job duration
- number and size of output files

This is the best way to decide whether settings such as `spark.sql.shuffle.partitions`, `coalesce`, memory, and partitioning need adjustment.

## Recommended Full Run Order

From inside the VS Code container terminal at `/app`:

```bash
python extract/bronze/raw_file_formatting.py
python extract/bronze/raw_data_conversion.py
python extract/bronze/text_to_parquet.py
python extract/silver/value_extraction_from_raw.py
python extract/silver/data_mapping.py
python transform/gold/data_transformation.py
python transform/gold/data_optimization.py
python load/snowflake_load.py
```

For development, run validation between stages:

```bash
python extract/bronze/testing.py
python extract/silver/testing.py
```

## Notes

- Run commands from `/app` inside the container.
- Keep raw data and generated Parquet outputs out of git.
- Use the Spark UI before changing performance settings.
- Prefer Parquet for every intermediate layer.
- Avoid `repartition` unless the job needs a deliberate full reshuffle.
- Use `coalesce` when reducing output files without a full shuffle is more important than perfectly balanced partitions.
- Use partition columns that match common filters, especially `category` and `reporting_period`.
