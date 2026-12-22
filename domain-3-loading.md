# SnowPro Core (COF-C03) — Domain 3.0: Data Loading, Unloading, and Connectivity

**Exam weighting:** 18%
**Sources:** Facts checked against docs.snowflake.com in December 2026. Snowflake changes features often, so re-check anything marked *(verify)*.

## Table of contents

- [3.1 Data loading and unloading](#31-data-loading-and-unloading)
  - [File formats](#31-data-loading-and-unloading--file-formats)
  - [Stages (internal, external, encryption)](#31-data-loading-and-unloading--stages)
  - [Directory tables](#31-data-loading-and-unloading--directory-tables)
  - [COPY INTO table (loading)](#31-data-loading-and-unloading--copy-into-table)
  - [Load metadata and file sizing](#31-data-loading-and-unloading--load-metadata-and-file-sizing)
  - [Transformations during load](#31-data-loading-and-unloading--transformations-during-load)
  - [Error handling](#31-data-loading-and-unloading--error-handling)
  - [COPY INTO location (unloading)](#31-data-loading-and-unloading--copy-into-location)
  - [PUT and GET](#31-data-loading-and-unloading--put-and-get)
- [3.2 Automated data ingestion](#32-automated-data-ingestion)
  - [Snowpipe](#32-automated-data-ingestion--snowpipe)
  - [Snowpipe Streaming](#32-automated-data-ingestion--snowpipe-streaming)
  - [Streams](#32-automated-data-ingestion--streams)
  - [Tasks](#32-automated-data-ingestion--tasks)
  - [Dynamic tables](#32-automated-data-ingestion--dynamic-tables)
- [3.3 Connectors and integrations](#33-connectors-and-integrations)
  - [Drivers](#33-connectors-and-integrations--drivers)
  - [Connectors (Kafka, Spark, Python)](#33-connectors-and-integrations--connectors)
  - [Storage integration](#33-connectors-and-integrations--storage-integration)
  - [API integration and external access](#33-connectors-and-integrations--api-integration-and-external-access)
  - [Git integration](#33-connectors-and-integrations--git-integration)
- [Quick-review cheat sheet](#quick-review-cheat-sheet)

---

## 3.1 Data loading and unloading

### 3.1 Data loading and unloading — File formats

**Core idea**: A file format tells Snowflake how to parse staged files (delimiter, compression, header, and so on). You can define one as a named object (`CREATE FILE FORMAT`) or inline in a stage or COPY statement. Snowflake loads structured (CSV) and semi-structured (JSON, Avro, ORC, Parquet, XML) data.

**Key facts**
- `TYPE` values: `CSV` (default), `JSON`, `AVRO`, `ORC`, `PARQUET`, `XML`.
- **Load vs unload support:**

  | Format | Load | Unload |
  |---|---|---|
  | CSV | Yes | Yes |
  | JSON | Yes | Yes (NDJSON only; only VARIANT columns) |
  | Parquet | Yes | Yes |
  | Avro, ORC, XML | Yes | **No** |

- **CSV defaults:** `FIELD_DELIMITER = ','`, `SKIP_HEADER = 0`, `PARSE_HEADER = FALSE`, `FIELD_OPTIONALLY_ENCLOSED_BY = NONE`, `NULL_IF = ('\N')`, `EMPTY_FIELD_AS_NULL = TRUE`, `ERROR_ON_COLUMN_COUNT_MISMATCH = TRUE`, `TRIM_SPACE = FALSE`, `SKIP_BLANK_LINES = FALSE`, `ENCODING = UTF8`, `COMPRESSION = AUTO`.
- **JSON:** `STRIP_OUTER_ARRAY = FALSE` (set TRUE to split a top-level `[...]` array into one row per element), `STRIP_NULL_VALUES = FALSE`, `ALLOW_DUPLICATE = FALSE`.
- **Parquet:** `BINARY_AS_TEXT = TRUE` by default (Snowflake recommends FALSE); `USE_LOGICAL_TYPE`; `USE_VECTORIZED_SCANNER = FALSE` by default.
- **XML (load only):** `STRIP_OUTER_ELEMENT`, `PRESERVE_SPACE`, `DISABLE_AUTO_CONVERT` (all default FALSE).
- **Compression:** CSV/JSON/XML support AUTO, GZIP, BZ2, BROTLI, ZSTD, DEFLATE, RAW_DEFLATE, NONE. Parquet supports AUTO, LZO, SNAPPY, NONE.
- Semi-structured data lands in a **VARIANT** column; VARIANT max size is **128 MB** per value (also ARRAY/OBJECT and VARCHAR). VARCHAR with no declared length defaults to **16,777,216 characters**; the 128 MB limit is in bytes.

**Exam traps**
- XML, Avro, and ORC are **load-only**. Unload supports only CSV, JSON, Parquet.
- `STRIP_OUTER_ARRAY` is a JSON option, not a COPY option.
- Default CSV `NULL_IF` is `\N`, not an empty string.

**SQL example**
```sql
CREATE FILE FORMAT my_csv
  TYPE = CSV
  FIELD_DELIMITER = ','
  SKIP_HEADER = 1
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  NULL_IF = ('NULL', '');
```

**Docs**: [CREATE FILE FORMAT](https://docs.snowflake.com/en/sql-reference/sql/create-file-format) · [Preparing data files](https://docs.snowflake.com/en/user-guide/data-load-considerations-prepare)

---

### 3.1 Data loading and unloading — Stages

**Core idea**: A stage is a location that holds files for loading or unloading. **Internal** stages store files inside Snowflake; **external** stages point to your own S3, GCS, or Azure storage. An external stage is just a pointer to a location in your own cloud storage; it is not the actual location that stores the files. Every user and every table gets a stage automatically; named stages are objects you create.

**Key facts**

| Stage | Reference | Created | Best for | Limits |
|---|---|---|---|---|
| User | `@~` | Automatically, one per user | One user loading into many tables | Can't alter/drop; no file format option; not accessible by other users |
| Table | `@%my_table` | Automatically, one per table | Many users loading into **one** table | Can't alter/drop; not a separate object (no grantable privileges; need table OWNERSHIP); **no transformations during load**; not for Iceberg tables |
| Named internal | `@my_stage` | `CREATE STAGE` | Regular loads, many users/tables | Most flexible; privileges can be granted |
| Named external | `@my_ext_stage` | `CREATE STAGE ... URL = '...'` | Data already in cloud storage | Needs storage integration or credentials (if private) |

- **External URL formats:** `s3://bucket/path/`, `gcs://bucket/path/`, `azure://account.blob.core.windows.net/container/path/`.
- **Internal stage encryption** (`ENCRYPTION = (TYPE = ...)`):
  - `SNOWFLAKE_FULL` (**default**): client-side encryption during PUT + server-side AES-256. Required for Tri-Secret Secure.
  - `SNOWFLAKE_SSE`: server-side only. Use it if you need pre-signed URLs or readable file downloads.
  - **Can't change the encryption type after the stage is created.**
- **External stage encryption options:** S3 `AWS_SSE_S3`, `AWS_SSE_KMS`, `AWS_CSE` (needs `MASTER_KEY`); GCS `GCS_SSE_KMS`; Azure `AZURE_CSE`. Default `NONE`. Only needed for encrypted files.
- Omitting `URL` in `CREATE STAGE` makes an internal stage.

**Exam traps**
- Table stages **don't support transforming data during load**. Use a named or user stage for `COPY ... FROM (SELECT ...)`.
- Snowpipe **can't** load from **user stages** (or temporary stages).
- PUT/GET work only with internal stages.

**SQL example**
```sql
CREATE STAGE my_s3_stage
  URL = 's3://my-bucket/raw/'
  STORAGE_INTEGRATION = my_s3_int
  FILE_FORMAT = my_csv;

LIST @my_s3_stage;
```

**Docs**: [Choosing an internal stage](https://docs.snowflake.com/en/user-guide/data-load-local-file-system-create-stage) · [CREATE STAGE](https://docs.snowflake.com/en/sql-reference/sql/create-stage)

---

### 3.1 Data loading and unloading — Directory tables

**Core idea**: A directory table is a built-in file catalog on a stage. It stores file-level metadata (path, size, last modified, URL) so you can query the list of files with SQL. It's mainly used for unstructured data pipelines.

**Key facts**
- Not a separate object; it's layered on an internal or external stage. Enable with `DIRECTORY = (ENABLE = TRUE)` at `CREATE STAGE` or via `ALTER STAGE`.
- Query: `SELECT * FROM DIRECTORY(@stage)`.
- Columns: `RELATIVE_PATH`, `SIZE`, `LAST_MODIFIED`, `MD5`, `ETAG`, `FILE_URL`.
- Refresh: manual `ALTER STAGE ... REFRESH`, or `AUTO_REFRESH = TRUE` using cloud event notifications (default FALSE).
- External stages: `REFRESH_ON_CREATE` defaults to TRUE.
- Billing: auto-refresh shows up as **Snowpipe** charges; manual refresh is a small cloud services charge.
- You can create a **stream** on a directory table to detect new/removed files.

**Exam traps**
- `ENABLE` defaults to FALSE; directory tables are off unless turned on.
- A directory table holds metadata only, not file contents.

**Docs**: [Directory tables](https://docs.snowflake.com/en/user-guide/data-load-dirtables) · [Query directory tables](https://docs.snowflake.com/en/user-guide/data-load-dirtables-query)

---

### 3.1 Data loading and unloading — COPY INTO table

**Core idea**: `COPY INTO <table>` bulk-loads staged files into a table using a **virtual warehouse** you provide. It runs as one transaction and remembers which files it already loaded, so rerunning it doesn't duplicate data.

**Key facts**
- File selection:
  - Path/prefix in the `FROM` clause.
  - `FILES = (...)`: max **1,000** file names; generally the **fastest**.
  - `PATTERN = '<regex>'`: generally the **slowest**.
- Key copy options and defaults:

  | Option | Default | Notes |
  |---|---|---|
  | `ON_ERROR` | `ABORT_STATEMENT` | Snowpipe default is `SKIP_FILE` |
  | `FORCE` | FALSE | TRUE ignores load metadata, can duplicate data |
  | `PURGE` | FALSE | TRUE deletes files after successful load (fails silently) |
  | `LOAD_UNCERTAIN_FILES` | FALSE | TRUE loads files whose metadata expired |
  | `MATCH_BY_COLUMN_NAME` | NONE | CASE_SENSITIVE / CASE_INSENSITIVE; JSON, Avro, ORC, Parquet, CSV |
  | `SIZE_LIMIT` | none | Stops after N bytes, but always loads at least 1 file |
  | `ENFORCE_LENGTH` / `TRUNCATECOLUMNS` | TRUE / FALSE | Opposites; use one |
  | `RETURN_FAILED_ONLY` | FALSE | Output lists only failed files |
  | `VALIDATION_MODE` | none | Dry run; see Error handling |
  | `FILE_PROCESSOR` | none | Loads **unstructured** files (e.g., PDFs) with a scanner (Document AI). Source must be a stage created with type **CUSTOM**. Preview. |
  | `LOAD_MODE` | `FULL_INGEST` | Only for loading **Parquet into Snowflake-managed Iceberg tables**: `FULL_INGEST` or `ADD_FILES_COPY` |

- Format options precedence (most specific wins): COPY statement > stage > table *(verify — precedence not stated on the pages checked)*.

**Exam traps**
- `MATCH_BY_COLUMN_NAME` **can't** be combined with a `SELECT` transformation or with `VALIDATION_MODE`.
- `FORCE = TRUE` reloads everything; `LOAD_UNCERTAIN_FILES = TRUE` only loads files of unknown status.
- Loading **unstructured** data with COPY → `FILE_PROCESSOR`, not `LOAD_MODE`. `LOAD_MODE` is a Parquet-to-Iceberg option.

**SQL example**
```sql
COPY INTO raw_orders
FROM @my_s3_stage/orders/
FILE_FORMAT = (FORMAT_NAME = 'my_csv')
PATTERN = '.*2026-12.*[.]csv[.]gz'
ON_ERROR = 'SKIP_FILE';
```

**Docs**: [COPY INTO table](https://docs.snowflake.com/en/sql-reference/sql/copy-into-table) · [Loading unstructured data with Document AI](https://docs.snowflake.com/en/user-guide/data-load-unstructured-data)

---

### 3.1 Data loading and unloading — Load metadata and file sizing

**Core idea**: Each table keeps **load metadata** for **64 days** (file name, size, ETag, rows, errors). COPY uses it to skip files already loaded. Files should be sized so the warehouse can load them in parallel.

**Key facts**
- Load metadata expires after **64 days**.
- If a file's `LAST_MODIFIED` is older than 64 days **and** the file wasn't loaded in the last 64 days **and** the table's initial load was over 64 days ago, the status is **uncertain** → COPY **skips** it by default. Use `LOAD_UNCERTAIN_FILES = TRUE` or `FORCE = TRUE`.
- Recommended file size: **100–250 MB compressed** (or larger). Parallel load operations can't exceed the number of files.
- Files of **100 GB+ are not recommended**. A load running over **24 hours** may be aborted.
- Snowpipe guidance: if reaching 100–250 MB takes over a minute, create a file about **once per minute**.
- Organizing staged files into date-based paths avoids the uncertain-status problem.

**Exam traps**
- 64 days = bulk COPY metadata (stored on the **table**). 14 days = Snowpipe metadata (stored on the **pipe**).
- Bigger is not always better: one huge file can't be split across warehouse threads as well as many medium files.

**Docs**: [Loading considerations](https://docs.snowflake.com/en/user-guide/data-load-considerations-load) · [Preparing data files](https://docs.snowflake.com/en/user-guide/data-load-considerations-prepare)

---

### 3.1 Data loading and unloading — Transformations during load

**Core idea**: You can use a `SELECT` inside `COPY INTO` to reorder, drop, or cast columns as data loads. It's a light transformation step, not full SQL.

**Key facts**
- **Supported:** column reorder, column omission, casts/conversion functions (`TO_DECIMAL`, `TO_TIMESTAMP`, ...), `ENFORCE_LENGTH`/`TRUNCATECOLUMNS`, sequences (`NEXTVAL`), autoincrement columns (omit them), scalar SQL UDFs.
- Columns are referenced **positionally**: `$1`, `$2`, or `$1:field` for semi-structured.
- **Not supported:** `WHERE`, `JOIN`, `GROUP BY`/aggregates, `ORDER BY`, `LIMIT`/`TOP`/`FETCH`, `FLATTEN`; `DISTINCT` not fully supported.
- Can't combine with `VALIDATION_MODE` or `MATCH_BY_COLUMN_NAME`. The `VALIDATE` function also fails for transforming loads.
- Metadata columns you can load: `METADATA$FILENAME`, `METADATA$FILE_ROW_NUMBER`, `METADATA$FILE_CONTENT_KEY`, `METADATA$FILE_LAST_MODIFIED`, `METADATA$START_SCAN_TIME`. They're only queryable by name (not in `SELECT *`).
- External functions can't be used in COPY transformations.

**Exam traps**
- No filtering (`WHERE`) during COPY. Load first, filter later.
- Table stages (`@%t`) don't support transformations.
- For load time, use `METADATA$START_SCAN_TIME` rather than a `CURRENT_TIMESTAMP` default.

**SQL example**
```sql
COPY INTO customers (customer_id, full_name, src_file)
FROM (
  SELECT $1::NUMBER, $2 || ' ' || $3, METADATA$FILENAME
  FROM @my_stage/customers/
)
FILE_FORMAT = (FORMAT_NAME = 'my_csv');
```

**Docs**: [Transforming data during a load](https://docs.snowflake.com/en/user-guide/data-load-transform) · [Querying metadata for staged files](https://docs.snowflake.com/en/user-guide/querying-metadata)

---

### 3.1 Data loading and unloading — Error handling

**Core idea**: `ON_ERROR` controls what happens when bad rows appear. `VALIDATION_MODE` is a dry run that checks files **without loading**. The `VALIDATE` function shows errors from a load **that already ran**.

**Key facts**
- `ON_ERROR` values:

  | Value | Behavior |
  |---|---|
  | `ABORT_STATEMENT` | Stop the whole load on first error (**bulk default**) |
  | `CONTINUE` | Load good rows, skip bad rows |
  | `SKIP_FILE` | Skip any file with an error (**Snowpipe default**); slower (buffers whole file) |
  | `SKIP_FILE_<n>` | Skip file if errors ≥ n |
  | `'SKIP_FILE_<n>%'` | Skip file if error % ≥ n |

- `VALIDATION_MODE` values: `RETURN_<n>_ROWS` (e.g., `RETURN_10_ROWS`), `RETURN_ERRORS`, `RETURN_ALL_ERRORS`. Loads nothing. **Not** allowed with transformations or `MATCH_BY_COLUMN_NAME`.
- `VALIDATE(table, JOB_ID => '<query_id>' | '_last')` returns rows rejected by a previous COPY. `'_last'` = last load in the current session.
  - Returns nothing if the COPY used `ON_ERROR = ABORT_STATEMENT` (the default).
  - Fails if the COPY transformed data.
- `RETURN_FAILED_ONLY = TRUE`: COPY output shows only files that failed (useful with `CONTINUE`).

**Exam traps**
- `VALIDATION_MODE` = **before** loading (no data loaded). `VALIDATE()` = **after** loading.
- Unload (`COPY INTO <location>`) supports only `VALIDATION_MODE = RETURN_ROWS`.

**SQL example**
```sql
-- Dry run
COPY INTO raw_orders FROM @my_stage
  FILE_FORMAT = (FORMAT_NAME = 'my_csv')
  VALIDATION_MODE = RETURN_ERRORS;

-- After a load with ON_ERROR = CONTINUE
SELECT * FROM TABLE(VALIDATE(raw_orders, JOB_ID => '_last'));
```

**Docs**: [COPY INTO table](https://docs.snowflake.com/en/sql-reference/sql/copy-into-table) · [VALIDATE](https://docs.snowflake.com/en/sql-reference/functions/validate)

---

### 3.1 Data loading and unloading — COPY INTO location

**Core idea**: `COPY INTO <location>` unloads a table or a query result into files on a stage (internal or external). Then you download them with GET (internal) or your cloud's tools (external).

**Key facts**
- Source can be a table **or any SELECT** (joins allowed).
- Formats: **CSV, JSON, Parquet only**. Default compression: gzip for CSV/JSON, Snappy for Parquet.
- `SINGLE = FALSE` (default) → multiple files in parallel. `SINGLE = TRUE` → one file.
- `MAX_FILE_SIZE` default **16 MB** (16777216 bytes); max **5 GB**. It's a target, not a hard cap.
- Default file names start with `data_`, e.g. `data_0_1_0.csv.gz` (suffix keeps parallel threads unique).
- `HEADER = FALSE` default (TRUE adds column headings to CSV; for Parquet keeps real column names).
- `OVERWRITE = FALSE` default.
- `PARTITION BY <expr>` writes files into folder paths by expression value (e.g., date). Not allowed with `SINGLE = TRUE` or `OVERWRITE = TRUE`; forces `INCLUDE_QUERY_ID = TRUE`.
- `DETAILED_OUTPUT = TRUE` returns one row per file.
- `VALIDATION_MODE = RETURN_ROWS` is the only validation option (shows the rows instead of writing them).

**Exam traps**
- Default unload produces **multiple** files, not one.
- XML/Avro/ORC can't be unloaded (you can cast to XML strings with `TO_XML` inside CSV/JSON/Parquet).
- **Checking whether a job succeeded:**
  - **Load results:** `COPY_HISTORY`, `LOAD_HISTORY`, `VALIDATE`.
  - **Unload results, or any other statement:** Query History, either the Snowsight page (Monitoring > Query History) or the `QUERY_HISTORY` view or function.
  - **Before running:** `VALIDATION_MODE`, a dry run that can't report on a job that already ran.

**SQL example**
```sql
COPY INTO @my_stage/export/orders_
FROM (SELECT order_id, order_date, amount FROM orders WHERE order_date >= '2026-01-01')
FILE_FORMAT = (TYPE = PARQUET)
HEADER = TRUE
MAX_FILE_SIZE = 104857600;
```

**Docs**: [COPY INTO location](https://docs.snowflake.com/en/sql-reference/sql/copy-into-location) · [Unloading overview](https://docs.snowflake.com/en/user-guide/data-unload-overview)

---

### 3.1 Data loading and unloading — PUT and GET

**Core idea**: `PUT` uploads local files to an **internal** stage; `GET` downloads files from an **internal** stage to your machine. Neither works with external stages (use cloud tools there).

**Key facts**
- **Can't run from Snowsight worksheets.** Use Snowflake CLI (`snow sql`), SnowSQL, or a driver/connector. (Snowsight has a separate UI upload to named internal stages.)
- `PUT` options: `AUTO_COMPRESS = TRUE` (gzip) by default; `SOURCE_COMPRESSION = AUTO_DETECT`; `PARALLEL` default **4** (1–99); `OVERWRITE = FALSE` (on GCP, PUT always overwrites).
- PUT encrypts files automatically (client-side + server-side AES-256 for `SNOWFLAKE_FULL` stages).
- Files under 64 MB upload whole; larger ones are chunked.
- `GET` options: `PARALLEL` default **10** (1–99); `PATTERN` regex filter. Files are decrypted automatically on download.
- Wildcards `*` and `?` work in PUT paths.

**Exam traps**
- PUT default `PARALLEL` = 4; GET default `PARALLEL` = 10.
- PUT/GET + external stage = wrong answer.

**SQL example**
```sql
PUT file:///tmp/data/orders_*.csv @my_stage/orders/ AUTO_COMPRESS = TRUE;
GET @my_stage/export/ file:///tmp/export/ PATTERN = '.*[.]parquet';
```

**Docs**: [PUT](https://docs.snowflake.com/en/sql-reference/sql/put) · [GET](https://docs.snowflake.com/en/sql-reference/sql/get)

---

## 3.2 Automated data ingestion

### 3.2 Automated data ingestion — Snowpipe

**Core idea**: Snowpipe is continuous, file-based loading. A **pipe** wraps one `COPY INTO` statement, and Snowflake runs it on **serverless** compute whenever new files arrive. Files are usually loaded within about a minute.

**Key facts**
- Two ways to trigger:
  - **Auto-ingest** (`AUTO_INGEST = TRUE`): cloud event notifications (S3 → SQS/SNS; GCS → Pub/Sub; Azure → Event Grid). GCS and Azure need a **notification integration**.
  - **REST API** (`insertFiles` endpoint): your app sends file names. Needs key pair (or workload identity federation) auth. Works with external stages, named internal stages, and table stages. `AUTO_INGEST` defaults to FALSE.
- Auto-ingest from internal stages is preview, AWS only *(verify)*.
- **Not supported:** user stages, temporary stages.
- **Load history:** **14 days**, stored on the **pipe**. Bulk COPY: 64 days on the table.
- **Billing:** fixed credits **per GB** loaded (docs example: 0.0037 credits/GB since Dec 2025); **no per-file charge** anymore. Text files billed on uncompressed size, binary (Parquet etc.) on stored size.
- Default `ON_ERROR = SKIP_FILE`.
- Pipe COPY can't use: `FILES`, `VALIDATION_MODE`, `FORCE`, `LOAD_UNCERTAIN_FILES`, `PURGE`, `RETURN_FAILED_ONLY`, `SIZE_LIMIT`, `ON_ERROR = ABORT_STATEMENT`.
- Load order **not guaranteed**. Snowpipe may split/combine files into multiple transactions.
- Pipe definitions can't be edited; recreate the pipe (this **drops its load metadata**).
- `ALTER PIPE ... REFRESH` queues files staged in the **last 7 days**. A paused pipe keeps queued messages for **14 days** before going stale.
- Check health with `SYSTEM$PIPE_STATUS('pipe_name')`.

| | Snowpipe | Bulk COPY |
|---|---|---|
| Compute | Serverless | Your warehouse |
| Billing | Per GB loaded | Warehouse run time |
| Load history | 14 days (pipe) | 64 days (table) |
| Default ON_ERROR | SKIP_FILE | ABORT_STATEMENT |
| Transactions | One or more, split by size | One per statement |

**Exam traps**
- Pipe and bulk COPY have **separate** metadata; mixing them on the same files can double-load.
- Truncating the table doesn't reset the pipe's load history.
- Snowpipe is still file-based (minutes latency); for row-level, seconds latency, use Snowpipe Streaming.

**SQL example**
```sql
CREATE PIPE orders_pipe
  AUTO_INGEST = TRUE
AS
  COPY INTO raw_orders
  FROM @my_s3_stage/orders/
  FILE_FORMAT = (FORMAT_NAME = 'my_csv');
```

**Docs**: [Snowpipe intro](https://docs.snowflake.com/en/user-guide/data-load-snowpipe-intro) · [Auto-ingest](https://docs.snowflake.com/en/user-guide/data-load-snowpipe-auto) · [Snowpipe costs](https://docs.snowflake.com/en/user-guide/data-load-snowpipe-billing)

---

### 3.2 Automated data ingestion — Snowpipe Streaming

**Core idea**: Snowpipe Streaming writes **rows** (not files) directly into tables through an SDK or REST API, with latency of seconds. There's no staging step. Data flows through **channels**.

**Key facts**
- Rows vs files: Snowpipe loads staged files; Streaming ingests rows/rowsets sent by your app (no stage, no files to manage).
- **Two architectures:**

  | | High-performance (recommended) | Classic |
  |---|---|---|
  | PIPE object | Yes; the pipe defines ingestion (default pipe available), supports COPY-style in-flight transforms | No pipe; channels write directly to the table |
  | SDK | Rust core; Java, Python, Node.js (and C++) SDKs, plus REST | `snowflake-ingest-sdk` (Java) |
  | Billing | Throughput-based: credits per **uncompressed GB** ingested | Serverless compute + active client connections |
  | Status | Current | Fully supported, **planned for future deprecation** |

- High-performance: up to **20 GB/s per table**; ingest-to-query latency as low as **~5 seconds**.
- **Channels** = logical path for rows into a table:
  - **Named channels**: ordered, exactly-once per channel using **offset tokens** (good for Kafka partitions, CDC).
  - **Elastic channels**: at-least-once, no ordering, Snowflake scales them.
- HP pipe `ON_ERROR` supports only `CONTINUE`.
- **Kafka connector** can use Snowpipe or Snowpipe Streaming (v3); v4 is built on high-performance Streaming.

**Exam traps**
- Streaming = row-based, low latency, no files. Snowpipe = file-based, ~1 minute.
- Offset tokens let the client know what was committed so it can resume without duplicates.
- The two complement each other; Streaming doesn't replace file loads.

**Docs**: [Snowpipe Streaming overview](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/data-load-snowpipe-streaming-overview) · [Classic architecture](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-classic-overview) · [HP cost](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-cost) · [HP limitations](https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-limitations)

---

### 3.2 Automated data ingestion — Streams

**Core idea**: A stream is change data capture (CDC) on an object. It stores only an **offset** (a bookmark), and when queried shows rows changed since that offset. Consuming it in a DML transaction moves the offset forward.

**Key facts**
- **Types:**

  | Type | Tracks | Sources |
  |---|---|---|
  | Standard (delta) | Inserts, updates, deletes, truncates (net change) | Tables, views, dynamic tables, Snowflake-managed Iceberg, directory tables |
  | Append-only | Inserts only | Standard tables, dynamic tables, Snowflake-managed Iceberg, views |
  | Insert-only | Inserts only | **External tables**, externally managed Iceberg |

- **Metadata columns:**
  - `METADATA$ACTION`: `INSERT` or `DELETE`.
  - `METADATA$ISUPDATE`: TRUE if part of an UPDATE. An UPDATE appears as a DELETE + INSERT pair, both with ISUPDATE = TRUE.
  - `METADATA$ROW_ID`: unique, immutable row ID.
- **Offset** advances only when the stream is used in a **DML** statement that commits (INSERT/MERGE/CTAS/COPY INTO location). A plain `SELECT` does **not** advance it.
- Repeatable read: all statements in one transaction see the same stream contents.
- **Staleness:** a stream goes stale if its offset falls outside the source's data retention. If retention < 14 days, Snowflake extends it up to `MAX_DATA_EXTENSION_TIME_IN_DAYS` (default **14**). Check `STALE_AFTER` in `SHOW STREAMS`/`DESCRIBE STREAM`. A stale stream must be recreated.
- One stream per consumer: two consumers sharing a stream steal each other's changes.
- `CHANGES` clause = read-only alternative that queries changes without an offset.
- Cost: warehouse to query the stream + extra storage from retention extension.

**Exam traps**
- Querying a stream doesn't consume it.
- A row inserted then deleted between offsets doesn't appear in a standard stream (net delta).
- External tables → insert-only streams only.

**SQL example**
```sql
CREATE STREAM orders_stream ON TABLE raw_orders APPEND_ONLY = TRUE;

INSERT INTO orders_clean (order_id, amount)
SELECT order_id, amount
FROM orders_stream
WHERE METADATA$ACTION = 'INSERT';  -- consumes stream, advances offset
```

**Docs**: [Introduction to streams](https://docs.snowflake.com/en/user-guide/streams-intro)

---

### 3.2 Automated data ingestion — Tasks

**Core idea**: A task runs SQL (one statement, a procedure call, or Snowflake Scripting) on a schedule or when a stream has data. Tasks can be chained into graphs (DAGs). Combined with streams, they build incremental pipelines.

**Key facts**
- **Compute:**
  - **Serverless**: omit `WAREHOUSE`; Snowflake sizes compute (XSMALL–XXLARGE). Needs `EXECUTE MANAGED TASK` privilege. Initial size default MEDIUM.
  - **User-managed**: `WAREHOUSE = my_wh`.
- **Schedule:** `SCHEDULE = '5 MINUTES'` (SECONDS/MINUTES/HOURS) or `SCHEDULE = 'USING CRON 0 9 * * MON-FRI America/Toronto'`.
- New tasks are **suspended**: run `ALTER TASK ... RESUME` (or `EXECUTE TASK` for a one-off run). Owner needs global `EXECUTE TASK` privilege.
- **WHEN clause** (e.g., `WHEN SYSTEM$STREAM_HAS_DATA('s')`): evaluated in the **cloud services layer**, needs no warehouse. If false, the run is skipped.
- **Triggered tasks:** no `SCHEDULE`, only `WHEN SYSTEM$STREAM_HAS_DATA(...)`. Run at most every **30 s** by default (`USER_TASK_MINIMUM_TRIGGER_INTERVAL_IN_SECONDS`, can lower to 10 s). Health check after 12 hours idle to prevent stream staleness. Not supported on streams on external tables or hybrid tables. Serverless triggered tasks need `TARGET_COMPLETION_INTERVAL`.
- **Task graphs (DAGs):**
  - One root task (holds schedule); children use `AFTER <parent>`; child tasks **can't have a schedule**.
  - Max **1,000** tasks per graph; max **100** parents and **100** children per task.
  - All tasks: same owner, same database and schema.
  - One optional **finalizer** task (`FINALIZE = root`) runs last, once no other task in the run is running or queued (used for cleanup). Max one per root; it can't have children.
  - To modify, suspend the root task.
  - Pass values with `SYSTEM$SET_RETURN_VALUE` / `SYSTEM$GET_PREDECESSOR_RETURN_VALUE`.
- Defaults: `USER_TASK_TIMEOUT_MS` = 3,600,000 (**1 hour**); `SUSPEND_TASK_AFTER_NUM_FAILURES` = **10**; `TASK_AUTO_RETRY_ATTEMPTS` = 0; `OVERLAP_POLICY = NO_OVERLAP` (replaces deprecated `ALLOW_OVERLAPPING_EXECUTION`).
- Only one instance of a scheduled task runs at a time; an overlapping run is skipped.

**Exam traps**
- Forgetting `RESUME`: a newly created task never runs.
- Only the root task has a schedule.
- `WHEN` false → no warehouse cost (small cloud services charge accumulates).

**SQL example**
```sql
CREATE TASK load_orders_task
  WAREHOUSE = transform_wh
  SCHEDULE = '5 MINUTES'
WHEN
  SYSTEM$STREAM_HAS_DATA('orders_stream')
AS
  INSERT INTO orders_clean (order_id, amount)
  SELECT order_id, amount FROM orders_stream;

ALTER TASK load_orders_task RESUME;
```

**Docs**: [Introduction to tasks](https://docs.snowflake.com/en/user-guide/tasks-intro) · [CREATE TASK](https://docs.snowflake.com/en/sql-reference/sql/create-task) · [Task graphs](https://docs.snowflake.com/en/user-guide/tasks-graphs) · [Triggered tasks](https://docs.snowflake.com/en/user-guide/tasks-triggered)

---

### 3.2 Automated data ingestion — Dynamic tables

**Core idea**: A dynamic table is defined by a `SELECT` and a **target lag**. Snowflake refreshes it automatically to stay within that lag. It's the declarative alternative to writing streams + tasks yourself.

**Key facts**
- `TARGET_LAG = '<n> seconds|minutes|hours|days'` or `DOWNSTREAM` (refresh only when a dependent dynamic table needs it). Minimum **60 seconds**.
- `WAREHOUSE` is **required** (refreshes run on it). Optional `INITIALIZATION_WAREHOUSE`.
- `REFRESH_MODE`: `AUTO` (**default**), `INCREMENTAL`, `FULL` (also `ADAPTIVE` and `CUSTOM_INCREMENTAL` in current docs). AUTO picks at creation time. **Can't ALTER** refresh mode; recreate instead.
  - Incremental = process only changed rows; Full = recompute the whole query.
- `INITIALIZE = ON_CREATE` (default, synchronous first refresh) or `ON_SCHEDULE`.
- Can chain dynamic tables into pipelines; Snowflake infers the dependency graph. A downstream table's lag must be ≥ its upstream's.
- Can't include stored procedures or external functions.
- Costs: warehouse compute + cloud services + storage.

| | Dynamic tables | Streams + tasks | Materialized views |
|---|---|---|---|
| Style | Declarative (SELECT) | Procedural (MERGE etc.) | Declarative |
| Purpose | Data pipelines | Custom pipeline logic | Speed up repeated queries |
| Joins/aggregations | Yes, multi-table | Yes (you code it) | **Single base table only** |
| Freshness | Target lag (≥ 1 min) | Your schedule | Always current |
| Query rewrite by optimizer | No | No | **Yes** |
| Procedures, external calls, IF/loops | No | Yes | No |

**Exam traps**
- Dynamic tables need a warehouse; they are not serverless.
- Materialized views = single table, auto query rewrite; dynamic tables = multi-table pipelines.
- Need sub-minute freshness or procedural logic → streams + tasks.

**SQL example**
```sql
CREATE DYNAMIC TABLE daily_sales
  TARGET_LAG = '10 minutes'
  WAREHOUSE = transform_wh
  REFRESH_MODE = INCREMENTAL
AS
  SELECT order_date, SUM(amount) AS total_amount
  FROM orders_clean
  GROUP BY order_date;
```

**Docs**: [About dynamic tables](https://docs.snowflake.com/en/user-guide/dynamic-tables-about) · [CREATE DYNAMIC TABLE](https://docs.snowflake.com/en/sql-reference/sql/create-dynamic-table) · [Comparison](https://docs.snowflake.com/en/user-guide/dynamic-tables-comparison)

---

## 3.3 Connectors and integrations

### 3.3 Connectors and integrations — Drivers

**Core idea**: Drivers let applications in other languages connect to Snowflake and run SQL. Pick the one matching your app's language or tool.

**Key facts**
- Official drivers: **JDBC**, **ODBC**, **Python**, **Go**, **Node.js**, **.NET**, **PHP PDO**.
- ODBC 4.x, Python, and JDBC 5.x are built on **Universal Core** (shared Rust library).
- All drivers support TLS 1.2 and 1.3 (except noted .NET/macOS case).
- JDBC: most Java-based BI/ETL tools. ODBC: generic client apps (e.g., Excel, many BI tools).

**Exam traps**
- A "driver" (JDBC/ODBC/etc.) is different from a "connector" (Kafka, Spark, Python connector). The Python connector appears on the drivers page.
- PUT/GET must be run from a driver/CLI, not Snowsight worksheets.

**Docs**: [Drivers](https://docs.snowflake.com/en/developer-guide/drivers)

---

### 3.3 Connectors and integrations — Connectors

**Core idea**: Connectors integrate Snowflake with other platforms. Kafka connector streams topics into tables; Spark connector moves data between Spark DataFrames and Snowflake; the Python connector is the standard Python DB API interface.

**Key facts**
- **Kafka connector**
  - Runs in a **Kafka Connect** cluster; **loads only** (Kafka → Snowflake). Confluent and open-source Apache Kafka builds.
  - Ingestion: Snowpipe (files) or Snowpipe Streaming. **v4** (recommended for new work) uses Snowpipe Streaming high-performance with a PIPE object, exactly-once and ordered delivery. v3 is supported but planned for deprecation.
  - v3 default table: two VARIANT columns, `RECORD_CONTENT` (message) and `RECORD_METADATA` (topic, partition, offset, key, headers, ...).
  - v3 Snowpipe mode creates per topic: one internal stage, one pipe **per partition**, one table (if none given).
  - Formats: JSON, Avro (Protobuf via converter).
  - No connector charge; you pay for Snowpipe/Streaming and storage.
- **Spark connector**
  - Bidirectional: read Snowflake into Spark DataFrames, write DataFrames to Snowflake.
  - Uses the **JDBC driver** under the hood.
  - **Query pushdown** (since 2.1.0): Spark plans run inside Snowflake.
  - Internal transfer (temp internal stage, recommended) vs external transfer (your S3/Azure; needed for jobs ≥ 36 hours).
- **Python connector**
  - Implements **PEP 249** (Python DB API v2): `Connection` and `Cursor` objects.
  - pip install `snowflake-connector-python` *(package name from memory; not stated on overview page)*; pandas helpers (`write_pandas`, `fetch_pandas_all`) documented on a sub-page *(verify)*.

**Exam traps**
- Kafka connector doesn't parse messages into columns by default (v3): everything lands in two VARIANT columns.
- Spark connector relies on JDBC.

**Docs**: [Kafka connector (v3)](https://docs.snowflake.com/en/user-guide/kafka-connector-overview) · [Kafka connector v4](https://docs.snowflake.com/en/connectors/kafkahp/about) · [Spark connector](https://docs.snowflake.com/en/user-guide/spark-connector-overview) · [Python connector](https://docs.snowflake.com/en/developer-guide/python-connector/python-connector)

---

### 3.3 Connectors and integrations — Storage integration

**Core idea**: A storage integration is an account-level object that stores a Snowflake-generated cloud identity (e.g., an AWS IAM role trust) for your external storage. Stages reference it instead of embedding access keys. Your cloud admin grants that identity access once.

**Key facts**
- **Why:** no credentials stored in stage definitions or COPY statements; one integration serves **many stages**; admins control allowed paths.
- Creating it needs `CREATE INTEGRATION` (only **ACCOUNTADMIN** by default) or `CREATE STORAGE INTEGRATION`.
- `STORAGE_PROVIDER`: `'S3'` (also `S3CHINA`, `S3GOV`), `'GCS'`, `'AZURE'`.
- `STORAGE_ALLOWED_LOCATIONS` (required list) and `STORAGE_BLOCKED_LOCATIONS`. Stage URL must match an allowed location.
- AWS: `STORAGE_AWS_ROLE_ARN`; Snowflake provides an IAM user ARN and external ID (`DESC INTEGRATION`) for the role's trust policy. Azure: `AZURE_TENANT_ID`.
- `CREATE OR REPLACE` on an integration **breaks** links with existing stages; fix with `ALTER STAGE ... SET STORAGE_INTEGRATION`.
- Gov/China regions: use `CREDENTIALS` in the stage instead.
- Alternative (`CREDENTIALS = (AWS_KEY_ID=... AWS_SECRET_KEY=...)` or Azure SAS token) works but isn't recommended.

**Exam traps**
- Storage integration = external **storage** access (stages). API integration = external **HTTPS APIs**. External access integration = **outbound network calls from UDF/procedure code**.
- It's an **account-level** object, not schema-level.

**SQL example**
```sql
CREATE STORAGE INTEGRATION my_s3_int
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::123456789012:role/snowflake_role'
  STORAGE_ALLOWED_LOCATIONS = ('s3://my-bucket/raw/');

DESC INTEGRATION my_s3_int;  -- get IAM user ARN + external ID for AWS trust policy
```

**Docs**: [CREATE STORAGE INTEGRATION](https://docs.snowflake.com/en/sql-reference/sql/create-storage-integration) · [CREATE STAGE](https://docs.snowflake.com/en/sql-reference/sql/create-stage)

---

### 3.3 Connectors and integrations — API integration and external access

**Core idea**: An **API integration** stores the connection and security info Snowflake needs to call an HTTPS service, used by **external functions** and **Git repositories**. **External network access** is the newer way for Python/Java/Scala UDF and procedure code to call outside endpoints directly.

**Key facts**
- **API integration:** `CREATE API INTEGRATION` (needs `CREATE INTEGRATION`, ACCOUNTADMIN by default).
  - `API_PROVIDER`: `aws_api_gateway` (and private/gov variants), `azure_api_management`, `google_api_gateway`, `git_https_api`, and others.
  - `API_ALLOWED_PREFIXES` / `API_BLOCKED_PREFIXES` (blocked wins); `API_AWS_ROLE_ARN` for AWS; `ENABLED` default TRUE.
- **External functions:** a UDF with no code that calls a **remote service** (e.g., AWS Lambda) through a **proxy service** (e.g., Amazon API Gateway) using an API integration.
  - **Scalar only**; JSON over HTTPS POST; rows sent in batches.
  - Can't be shared via Secure Data Sharing, can't be used in COPY transformations or `DEFAULT` clauses, can't be used in dynamic tables.
  - Billed as normal warehouse + data transfer + the remote provider's charges.
- **External network access:** objects involved:
  1. **Network rule** (`MODE = EGRESS`, `TYPE = HOST_PORT`, `VALUE_LIST` of hosts).
  2. **Secret** (optional, for credentials).
  3. **External access integration**: `ALLOWED_NETWORK_RULES`, `ALLOWED_AUTHENTICATION_SECRETS`, `ENABLED`.
  - UDF/procedure references it with `EXTERNAL_ACCESS_INTEGRATIONS = (...)` and `SECRETS = (...)`. No proxy service needed.

**Exam traps**
- External functions need a **proxy** (API Gateway etc.); external access calls endpoints directly from handler code.
- Both are integrations, created at account level by ACCOUNTADMIN (by default).

**SQL example**
```sql
CREATE NETWORK RULE weather_api_rule
  MODE = EGRESS
  TYPE = HOST_PORT
  VALUE_LIST = ('api.weather.example.com');

CREATE EXTERNAL ACCESS INTEGRATION weather_api_int
  ALLOWED_NETWORK_RULES = (weather_api_rule)
  ENABLED = TRUE;
```

**Docs**: [CREATE API INTEGRATION](https://docs.snowflake.com/en/sql-reference/sql/create-api-integration) · [External functions](https://docs.snowflake.com/en/sql-reference/external-functions-introduction) · [External network access](https://docs.snowflake.com/en/developer-guide/external-network-access/external-network-access-overview) · [CREATE EXTERNAL ACCESS INTEGRATION](https://docs.snowflake.com/en/sql-reference/sql/create-external-access-integration)

---

### 3.3 Connectors and integrations — Git integration

**Core idea**: A **Git repository** object is a read-only clone of a remote Git repo inside a schema. You can list its files like a stage and run code from it (e.g., `EXECUTE IMMEDIATE FROM`). It connects through an API integration.

**Key facts**
- Requires an **API integration** with `API_PROVIDER = git_https_api`; optional **secret** (username + personal access token) or OAuth; public repos need no credentials.
- `CREATE GIT REPOSITORY ... ORIGIN = 'https://...' API_INTEGRATION = ... GIT_CREDENTIALS = ...`. **HTTPS only**. Schema-level object.
- Providers: GitHub, GitLab, Bitbucket, Azure DevOps, AWS CodeCommit (and custom HTTPS URLs).
- **Read-only:** can't commit or push from the clone (use Git **workspaces** in Snowsight for that).
- Update with `ALTER GIT REPOSITORY ... FETCH` (manual). Code uses the version from the last fetch.
- Paths: `@repo/branches/<branch>/...`, `@repo/tags/<tag>/...`, `@repo/commits/<hash>/...`.
- Stored procedures, UDFs, and tasks can use repo files as handler code.
- Repos over **2 GB** not supported.
- Privileges: `CREATE GIT REPOSITORY` on schema, `USAGE` on API integration and secret.

**Exam traps**
- Git repo object ≠ CI/CD requirement; it's read-only.
- Uses an **API integration** (not a storage integration).

**SQL example**
```sql
ALTER GIT REPOSITORY my_repo FETCH;
LS @my_repo/branches/main;
EXECUTE IMMEDIATE FROM @my_repo/branches/main/sql/setup.sql;
```

**Docs**: [Git overview](https://docs.snowflake.com/en/developer-guide/git/git-overview) · [Git setup](https://docs.snowflake.com/en/developer-guide/git/git-setting-up) · [Git operations](https://docs.snowflake.com/en/developer-guide/git/git-operations) · [CREATE GIT REPOSITORY](https://docs.snowflake.com/en/sql-reference/sql/create-git-repository)

---

## Quick-review cheat sheet

1. **Load metadata:** bulk COPY = **64 days** (on table); Snowpipe = **14 days** (on pipe).
2. **File size:** **100–250 MB compressed**; avoid 100 GB+ files; Snowpipe: ~1 file per minute.
3. **ON_ERROR default:** bulk COPY `ABORT_STATEMENT`; Snowpipe `SKIP_FILE`.
4. **VALIDATION_MODE** = dry run before load (`RETURN_n_ROWS`, `RETURN_ERRORS`, `RETURN_ALL_ERRORS`); **VALIDATE()** = errors after load (`JOB_ID => '_last'`). Neither works with transformations.
5. **Stages:** `@~` user, `@%t` table (no transforms, can't alter/drop), `@name` named. Snowpipe can't use user stages.
6. **Unload formats:** CSV, JSON, Parquet only. XML/Avro/ORC are load-only.
7. **Unload defaults:** multiple files (`SINGLE = FALSE`), `MAX_FILE_SIZE` 16 MB (max 5 GB), names start `data_`.
8. **PUT/GET:** internal stages only; not from Snowsight worksheets; PUT auto-gzips; PARALLEL default PUT 4, GET 10.
9. **COPY transformations:** reorder/omit/cast, `METADATA$FILENAME` etc.; **no** WHERE, JOIN, GROUP BY, FLATTEN, ORDER BY, LIMIT.
10. **FILES** list max **1,000** (fastest); PATTERN regex slowest; `FORCE = TRUE` reloads and can duplicate.
11. **Snowpipe:** serverless, billed **per GB** (no per-file fee now); auto-ingest via cloud events, or REST `insertFiles`; `ALTER PIPE REFRESH` = last 7 days.
12. **Snowpipe Streaming:** rows not files, via channels; offset tokens for exactly-once; HP architecture uses a PIPE object, billed per uncompressed GB.
13. **Streams:** offset only; advance only on committed DML; `METADATA$ACTION`, `METADATA$ISUPDATE`, `METADATA$ROW_ID`; UPDATE = DELETE + INSERT; staleness extension up to 14 days; external tables = insert-only.
14. **Tasks:** created **suspended** (RESUME); serverless vs warehouse; WHEN checked in cloud services (no warehouse); graph max 1,000 tasks, 100 parents/children; only root has a schedule; triggered tasks every 30 s min by default; timeout default 1 hour; auto-suspend after 10 failures.
15. **Dynamic tables:** SELECT + `TARGET_LAG` (min 60 s or `DOWNSTREAM`), need a warehouse, `REFRESH_MODE` AUTO default (incremental/full); vs MVs: MVs single table + query rewrite.
16. **Integrations:** storage integration (stages, no creds, account-level, ACCOUNTADMIN by default); API integration (external functions via proxy, Git `git_https_api`); external access integration (network rule EGRESS + secret, used by UDF/procedure code).
17. **Git repository object:** read-only clone, HTTPS only, `ALTER GIT REPOSITORY ... FETCH`, `EXECUTE IMMEDIATE FROM @repo/branches/main/...`.
