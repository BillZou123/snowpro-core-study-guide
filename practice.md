# Practice Exam Notes

Lessons from practice exam questions, grouped by domain. Each entry links to the related section of the domain study files.

## Domain 1: Snowflake AI Data Cloud Features and Architecture

### Q: Which variable templating syntaxes does Snowflake CLI use?

**Question:** A user is automating a data pipeline using the Snowflake CLI and needs to pass variables into SQL scripts. Which variable templating syntaxes should be used? (Choose two.)

- A. STANDARD
- B. LEGACY
- C. JINJA
- D. NONE
- E. ALL

**Answer: A, B**

**Why:** `snow sql` resolves variables using the syntaxes set by `--enable-templating`. By default only **STANDARD** and **LEGACY** are enabled, so those are the two that work without extra flags.

| Value | Syntax | Default |
|---|---|---|
| **STANDARD** | `<% variable_name %>` (the one Snowflake recommends) | **Enabled** |
| **LEGACY** | `&variable_name` or `&{ variable_name }` (SnowSQL style, kept for old scripts) | **Enabled** |
| JINJA | `{{ variable_name }}` | Disabled. Turn on with `--enable-templating JINJA` |
| ALL | All of the above | Disabled |
| NONE | No templating | Disabled |

Pass values with `-D` / `--variable`:

```bash
snow sql -q "SELECT * FROM <% database %>.logs" -D "database=dev"
```

**Wrong options:**

- **C. JINJA:** a real syntax, but it's off by default and only works with `--enable-templating JINJA`.
- **D. NONE and E. ALL:** values of the `--enable-templating` option, not syntaxes. Both are off by default.

**Remember:**

- **Defaults:** STANDARD and LEGACY are on; JINJA is off.
- **Syntax by value:** `<% %>` is STANDARD, `&var` is LEGACY, `{{ }}` is JINJA.
- **Order:** JINJA variables, if enabled, are resolved after STANDARD and LEGACY.
- **Combining syntaxes:** you can repeat the flag to choose several, for example `--enable-templating JINJA --enable-templating STANDARD`. Doing that turns LEGACY off, because you replaced the default list.
- **Project files:** variables from the `env` section of `snowflake.yml` are referenced as `<% ctx.env.<name> %>` and overridden with `--env key=value`.
- **Community answers:** many voters on the practice site picked B, C or A, C. The docs back A, B.

**Related notes:**

- [domain-1-architecture.md: Snowflake CLI](domain-1-architecture.md#12-interfaces--snowflake-cli): what Snowflake CLI is, what it replaces (SnowSQL), and the templating syntaxes table.

**Docs:** [Executing SQL with Snowflake CLI: using variables for SQL templates](https://docs.snowflake.com/en/developer-guide/snowflake-cli/sql/execute-sql) · [`snow sql` command reference](https://docs.snowflake.com/en/developer-guide/snowflake-cli/command-reference/sql-commands/sql)

### Q: Which interfaces let users connect to Snowflake with Python?

**Question:** Which interface or service allow users to connect to Snowflake with Python? (Choose two.)

- A. Snowpark API
- B. Snowsight
- C. Streamlit in Snowflake
- D. AI_EXTRACT
- E. Snowflake CLI

**Answer: A, C**

**Why:** both are ways to **write Python code** that works with Snowflake data.

- **Snowpark API:** a Python library (also available for Java and Scala) for building DataFrame queries, UDFs and stored procedures. The work runs inside Snowflake.
- **Streamlit in Snowflake:** you write a data app in Python, and it runs inside Snowflake, querying data through a Snowpark session.

**Wrong options:**

- **E. Snowflake CLI:** a command-line tool (`snow ...`) for managing objects, running SQL and deploying apps. It's installed with pip, but you use it by typing commands, not by writing Python code.
- **B. Snowsight:** the web UI. It does have Snowpark Python worksheets, but the exam treats it as the UI, not as the Python interface. Pick the options that *are* Python.
- **D. AI_EXTRACT:** a Cortex AI SQL function for pulling fields out of text or documents. It's a SQL function, not a connection method.

**Remember:**

- **Python ways into Snowflake:** Snowpark, Streamlit in Snowflake, the **Snowflake Connector for Python**, and Notebooks.
- **Not Python interfaces:** Snowflake CLI (command-line), Snowsight (UI), and AI functions (SQL).
- **If the Python connector is an option,** it's always correct for "connect with Python".

**Related notes:**

- [domain-1-architecture.md: Snowpark](domain-1-architecture.md#16-aiml--snowpark): Snowpark DataFrames, UDFs and stored procedures.
- [domain-1-architecture.md: Streamlit in Snowflake](domain-1-architecture.md#16-aiml--streamlit-in-snowflake): Python apps that run inside Snowflake.
- [domain-1-architecture.md: Snowflake CLI](domain-1-architecture.md#12-interfaces--snowflake-cli) and [Snowsight](domain-1-architecture.md#12-interfaces--snowsight): the command-line tool and the web UI.
- [domain-1-architecture.md: Cortex AI SQL functions](domain-1-architecture.md#16-aiml--snowflake-cortex-ai-sql-functions): `AI_EXTRACT` and the other AI functions.
- [domain-3-loading.md: Drivers](domain-3-loading.md#33-connectors-and-integrations--drivers) and [Connectors](domain-3-loading.md#33-connectors-and-integrations--connectors): the Snowflake Connector for Python.

### Q: Which feature finds the department behind a revenue shortfall?

**Question:** Which feature or service should be used to identify data about a department that was responsible for a recent revenue shortfall?

- A. Snowpark
- B. Snowpipe
- C. ML Functions
- D. AI_EXTRACT

**Answer: C**

**Why:** **Top Insights** is one of Snowflake's ML Functions. It does *key driver analysis*: it finds which segments (departments, locations, customers and so on) explain a change in a metric. The docs give almost exactly this question as their example, finding the factors "responsible for a recent revenue shortfall". You call it from SQL, and no ML expertise is needed.

```sql
CREATE SNOWFLAKE.ML.TOP_INSIGHTS IF NOT EXISTS my_insights();

CALL my_insights!GET_DRIVERS(
    INPUT_DATA => TABLE(revenue_view),
    LABEL_COLNAME => 'is_recent',   -- BOOLEAN: FALSE = control, TRUE = test
    METRIC_COLNAME => 'revenue'
);
```

**Wrong options:**

- **A. Snowpark:** a framework for writing your own Python, Java or Scala code. You could build this analysis yourself, but it isn't a ready-made feature for it.
- **B. Snowpipe:** continuous data loading. It doesn't analyze anything.
- **D. AI_EXTRACT:** a Cortex AI function that pulls fields out of text and documents. It doesn't explain why a metric changed.

**Remember:**

- **ML Functions** are SQL-callable ML features that need no ML expertise:

  | Function | Use it to |
  |---|---|
  | Forecasting | Predict future values of a time series |
  | Anomaly Detection | Flag values that differ from what's expected |
  | Classification | Sort rows into classes |
  | Top Insights | Find which segments drove a metric's change |

- **Match the question wording:**
  - "why did the metric change" or "which segment is responsible" → **Top Insights**
  - "predict" → Forecasting
  - "unusual values" → Anomaly Detection
- **Exam wording:** the exam often names the umbrella, **ML Functions**, rather than the specific function, so learn both names.
- **Don't confuse with Cortex AI functions** (`AI_EXTRACT`, `AI_COMPLETE` and so on). Those run LLMs over text and documents. ML Functions run classic ML models over your tables.

**Related notes:**

- [domain-1-architecture.md: Snowflake ML](domain-1-architecture.md#16-aiml--snowflake-ml): lists ML Functions (`FORECAST`, `ANOMALY_DETECTION`, classification, Top Insights).
- [domain-1-architecture.md: Cortex AI SQL functions](domain-1-architecture.md#16-aiml--snowflake-cortex-ai-sql-functions): `AI_EXTRACT` and the other LLM functions.

**Docs:** [Top Insights](https://docs.snowflake.com/en/user-guide/ml-functions/top-insights) · [ML Functions overview](https://docs.snowflake.com/en/guides-overview-ml-functions)

### Q: Which table type fits a lakehouse with ACID and schema evolution?

**Question:** A Snowflake Practitioner is designing a data lakehouse architecture that requires:

1. Support for ACID transactions to ensure data consistency
2. The ability to evolve schemas over time without rewriting existing data
3. Efficient querying capabilities on large datasets

Which table type meets these requirements?

- A. Permanent
- B. Iceberg
- C. External
- D. Transient

**Answer: B**

**Why:** the word **"lakehouse"** is the main clue. Apache Iceberg is an open table format built for lakehouses: data stays in open Parquet files in your own cloud storage, through an **external volume**, but behaves like a full table.

| Requirement | How Iceberg meets it |
|---|---|
| ACID transactions | Snapshot-based metadata: every write is atomic, and readers always see a consistent snapshot. |
| Schema evolution without rewriting | Columns are tracked by ID, so you can add, drop or rename them without rewriting data files. |
| Efficient queries on large data | Parquet files plus metadata (manifests, column statistics) allow file pruning, and Snowflake queries them at near-native speed. |

**Wrong options:**

- **C. External:** the trap. External tables also keep data in your own storage, but they're **read-only** (no DML, so no ACID writes) and slower, with no Time Travel.
- **A. Permanent:** standard tables do support ACID, schema changes and fast queries, but the data is in Snowflake's own format, not open storage, so it isn't a lakehouse.
- **D. Transient:** about persistence (no Fail-safe, Time Travel of 0–1 day), not this use case.

**Remember:**

- **Cue words:** "lakehouse", "open table format", "data in our own cloud storage, but with ACID or writes" → **Iceberg**.
- **External vs Iceberg:**

  | | External table | Iceberg table |
  |---|---|---|
  | Writes / DML | Read-only | Full read/write (Snowflake catalog) |
  | ACID | No | Yes |
  | Time Travel | No | Yes |
  | Performance | Slower | Near-native |

- **Two kinds of Iceberg table:**
  - **Snowflake-managed** (Snowflake is the catalog): full read/write.
  - **Externally managed** (catalog such as AWS Glue or Snowflake Open Catalog): Snowflake reads, and writes depend on the catalog setup.
- **No Fail-safe** for Iceberg tables on your own external volume.

**Related notes:**

- [domain-1-architecture.md: Table types](domain-1-architecture.md#15-storage--table-types-with-time-travel--fail-safe): the comparison table with Iceberg, external, permanent and transient tables, including Time Travel and Fail-safe for each.

**Docs:** [Apache Iceberg tables](https://docs.snowflake.com/en/user-guide/tables-iceberg) · [External tables](https://docs.snowflake.com/en/user-guide/tables-external-intro)

### Q: Which object can a UDF reference?

**Question:** Which object can be referenced from a User-Defined Function (UDF)?

- A. View
- B. Stream
- C. External table
- D. Materialized view

**Answer: A**

**Why:** the Snowflake docs explicitly say a SQL UDF body can query **tables, views and other functions**. That makes View the only option the docs directly support.

```sql
CREATE FUNCTION active_user_count()
RETURNS NUMBER
AS
$$
    SELECT COUNT(*) FROM active_users_v   -- a view
$$;
```

**Wrong options:** the answer key marks these wrong, but I couldn't find a Snowflake docs page that says a UDF *can't* reference a stream, external table or materialized view. Treat them as "not documented as supported", and on the exam pick the option the docs name.

- **B. Stream:** streams are normally read by DML (e.g., `INSERT ... SELECT FROM stream`) to advance their offset, and UDFs can't run DML.
- **C. External table** and **D. Materialized view:** special table types. The docs only name tables, views and functions.

**Remember:**

- **What a SQL UDF body can reference:** tables, views and other functions.
- **Owner's privileges:** referenced objects are accessed with the **function owner's** privileges. The caller only needs USAGE on the function, not access to the underlying tables or views.
- **Unqualified names:** an unqualified table name resolves in the **schema that contains the function**.
- **No dynamic SQL:** a SQL UDF can't build object names at run time, e.g. `IDENTIFIER(:table_name)`. Use a stored procedure for that.
- **No DDL/DML:** UDFs can only run queries.

**Related notes:**

- [domain-1-architecture.md: User-defined functions](domain-1-architecture.md#13-objects--user-defined-functions-udfs-udtfs-udafs): UDF kinds, secure UDFs, and UDF vs stored procedure.
- [domain-3-loading.md: Streams](domain-3-loading.md#32-automated-data-ingestion--streams): how stream offsets advance.

**Docs:** [Introduction to SQL UDFs](https://docs.snowflake.com/en/developer-guide/udf/sql/udf-sql-introduction) · [SQL UDF limitations](https://docs.snowflake.com/en/developer-guide/udf/sql/udf-sql-limitations)

---

## Domain 2: Account Management and Data Governance

### Q: Which feature lets you audit how sensitive data is accessed over time?

**Question:** Which feature allows users to audit how sensitive data is being accessed over time?

- A. Column-level security
- B. Row-level security
- C. Tag-based masking policy
- D. Object tagging

**Answer: D**

**Why:** tags are for **tracking and monitoring** sensitive data. You label columns (e.g., `pii = 'email'`), then find every tagged object with `TAG_REFERENCES`. Joining that to `ACCESS_HISTORY` shows who read the tagged columns and when. The other three options **protect** data; they don't track it.

```sql
-- 1. Which columns are tagged as PII?
SELECT
    object_database,
    object_schema,
    object_name,
    column_name,
    tag_value
FROM snowflake.account_usage.tag_references
WHERE tag_name = 'PII'
  AND domain = 'COLUMN'
LIMIT 100;

-- 2. Who accessed which objects and columns recently?
--    (direct_objects_accessed is JSON listing the columns each query read)
SELECT
    user_name,
    query_start_time,
    direct_objects_accessed
FROM snowflake.account_usage.access_history
WHERE query_start_time >= DATEADD(DAY, -30, CURRENT_TIMESTAMP())
LIMIT 100;
```

**Wrong options:**

- **A. Column-level security (masking policies):** hides column values from roles that shouldn't see them. It enforces access; it doesn't audit it.
- **B. Row-level security (row access policies):** controls which rows a role can see. Also enforcement.
- **C. Tag-based masking policy:** the tempting one, because it involves tags. It attaches a masking policy to a tag so tagged columns are masked automatically, which is still **enforcement**. Many people on the practice site picked C.

**Remember:**

- **Protect vs track:**
  - "Hide, restrict or mask" → masking policies, row access policies, tag-based masking.
  - "Classify, track, monitor or audit" → **object tagging**.
- **The full audit trail** comes from `ACCOUNT_USAGE.ACCESS_HISTORY` (Enterprise+), which records which columns each query read or wrote. Tags tell you *which* columns are sensitive. If "Access History" is an option, it's also a strong answer.
- **Edition:** basic tagging works on all editions. Tag-based masking and access history need Enterprise+.

**Related notes:**

- [domain-2-governance.md: Object tagging and tag-based masking](domain-2-governance.md#22-data-governance--object-tagging-and-tag-based-masking): tags as labels for tracking, and the `TAG_REFERENCES` view.
- [domain-2-governance.md: Data lineage and access history](domain-2-governance.md#22-data-governance--data-lineage-and-access-history): `ACCESS_HISTORY` and what it records.
- [domain-2-governance.md: Column-level security](domain-2-governance.md#22-data-governance--column-level-security-masking-policies-external-tokenization) and [Row-level security](domain-2-governance.md#22-data-governance--row-level-security-row-access-policies): the protection features.

**Docs:** [Introduction to object tagging](https://docs.snowflake.com/en/user-guide/object-tagging/introduction) · [Access History](https://docs.snowflake.com/en/user-guide/access-history)

---

## Domain 3: Data Loading, Unloading, and Connectivity

### Q: Which query operator forces a dynamic table into full refresh?

**Question:** A Developer has scheduled a dynamic table to refresh incrementally, but the process uses a full refresh instead. When used, which query operator will cause a full refresh instead of the scheduled incremental refresh?

- A. DISTINCT
- B. GROUP BY
- C. LATERAL JOIN
- D. UNION ALL

**Answer: C**

**Why:** Incremental refresh doesn't support a LATERAL join. The one exception is `LATERAL FLATTEN()`, which is supported. When a dynamic table's query uses something incremental refresh can't handle, Snowflake recomputes the whole result on every refresh instead.

```sql
-- Supported incrementally: LATERAL FLATTEN
SELECT p.id, f.value
FROM products AS p,
     LATERAL FLATTEN(INPUT => p.attributes) AS f;

-- Not supported incrementally: LATERAL join to a subquery
SELECT o.id, x.total
FROM orders AS o,
     LATERAL (SELECT SUM(amount) AS total
              FROM items AS i
              WHERE i.order_id = o.id) AS x;
```

**Wrong options:** all three support incremental refresh.

- **A. DISTINCT:** supported.
- **B. GROUP BY:** supported. Only `GROUP BY ROLLUP`, `CUBE` and `GROUPING SETS` aren't.
- **D. UNION ALL:** supported. Plain `UNION` has also been supported since August 2025.

**Remember:**

- **Mode matters:**
  - With `REFRESH_MODE = AUTO` (the default), an unsupported query is created successfully but resolves to **FULL**.
  - With `REFRESH_MODE = INCREMENTAL`, **creating the table fails** with an error.
  - `SHOW DYNAMIC TABLES` shows the reason in `refresh_mode_reason` (`QUERY_NOT_SUPPORTED_FOR_INCREMENTAL`).
- **Other common constructs that aren't supported incrementally:**
  - `WITH RECURSIVE`, `CONNECT BY`
  - `EXCEPT`, `INTERSECT`, `MINUS`
  - `LIMIT`, `TOP`
  - subqueries outside FROM (e.g., `WHERE IN (SELECT ...)`)
  - `SAMPLE`
  - UDTFs, external functions
  - non-deterministic functions such as `RANDOM()`
- **Community votes:** answers marked "most voted" on practice sites are sometimes wrong on dynamic table questions (here many voted A). Dynamic table support changes often, so check the docs.

**Related notes:**

- [domain-3-loading.md: Dynamic tables](domain-3-loading.md#32-automated-data-ingestion--dynamic-tables): `REFRESH_MODE` values, AUTO as the default, and that you can't ALTER the refresh mode (you recreate the table instead).
- [domain-1-architecture.md: Table types](domain-1-architecture.md#15-storage--table-types-with-time-travel--fail-safe): dynamic tables in the table-types comparison table.
- [domain-4-performance.md: Semi-structured data (VARIANT, OBJECT, ARRAY)](domain-4-performance.md#44-data-transformation-semi-structured-data-variant-object-array): how `LATERAL FLATTEN` works.

**Docs:** [Supported queries for dynamic tables](https://docs.snowflake.com/en/user-guide/dynamic-tables/supported-queries)

### Q: Which COPY INTO parameter loads unstructured data?

**Question:** When using the `COPY INTO <table>` command, which parameter should be used to load unstructured data?

- A. FORCE
- B. LOAD_UNCERTAIN_FILES
- C. FILE_PROCESSOR
- D. LOAD_MODE

**Answer: C**

**Why:** `FILE_PROCESSOR` is the copy option for loading **unstructured** files such as PDFs and documents. It runs a scanner, currently **Document AI**, over each file and loads the extracted results into a table. The files must sit in a stage created with type **CUSTOM**, and that kind of stage can only be used with `FILE_PROCESSOR`. The feature is in **preview**.

```sql
COPY INTO my_table
FROM @custom_stage
FILE_PROCESSOR = (
    SCANNER = 'document_ai'
    SCANNER_OPTIONS = (...)  -- Document AI project and model details
);
```

**Wrong options:** all three are real copy options, but none of them is for unstructured data.

| Option | What it really does | Default |
|---|---|---|
| `FORCE` | Reloads all files, even ones already loaded and unchanged. Can duplicate data. | FALSE |
| `LOAD_UNCERTAIN_FILES` | Loads files whose load status is unknown because their load metadata is older than 64 days. | FALSE |
| `LOAD_MODE` | Picks how **Parquet** files load into a **Snowflake-managed Iceberg table**: `FULL_INGEST` or `ADD_FILES_COPY`. | `FULL_INGEST` |

**Remember:**

- **FILE_PROCESSOR:** for unstructured files, using the Document AI scanner, and needs a CUSTOM stage.
- **LOAD_MODE:** for Parquet files loaded into Iceberg tables.
- **One community comment is wrong:** it claims `LOAD_MODE = FULL_INGEST` loads PDFs, audio and video into a VARIANT. `FULL_INGEST` is a Parquet-to-Iceberg mode and has nothing to do with unstructured files.
- **Other ways to work with unstructured data:** directory tables, file URLs, and UDFs that read staged files. They don't use COPY INTO.

**Related notes:**

- [domain-3-loading.md: COPY INTO table](domain-3-loading.md#31-data-loading-and-unloading--copy-into-table): the copy options table, including `FORCE`, `LOAD_UNCERTAIN_FILES`, `FILE_PROCESSOR` and `LOAD_MODE`.
- [domain-3-loading.md: Load metadata and file sizing](domain-3-loading.md#31-data-loading-and-unloading--load-metadata-and-file-sizing): the 64-day load metadata and when a file's status becomes uncertain.
- [domain-4-performance.md: Unstructured data (directory tables and file URLs)](domain-4-performance.md#44-data-transformation-unstructured-data-directory-tables-and-file-urls): the other ways to work with unstructured files.

**Docs:** [Loading unstructured data with Document AI](https://docs.snowflake.com/en/user-guide/data-load-unstructured-data) · [CREATE STAGE](https://docs.snowflake.com/en/sql-reference/sql/create-stage) · [COPY INTO table](https://docs.snowflake.com/en/sql-reference/sql/copy-into-table)

---

## Domain 4: Performance Optimization, Querying, and Transformation

### Q: Which values slow queries and increase storage in a VARIANT column?

**Question:** Which types of values lead to slower queries and increased storage consumption when placed within a VARIANT column? (Choose two.)

- A. JSON null values
- B. Floating-point numbers
- C. Arrays
- D. Vectors
- E. Timestamps within strings

**Answer: C, E**

**Why:** Snowflake recommends flattening these into separate relational columns "for better pruning and less storage consumption":

- Dates and timestamps stored as strings, especially non-ISO 8601 formats
- Numbers within strings
- Arrays

Values JSON has no native type for, like dates and timestamps, are stored as strings in a VARIANT. Operations on them are slower and take more space than in a column with the proper data type.

**Wrong options:**

- **A. JSON null values:** a tempting distractor. JSON nulls do affect performance in a different way: an element that contains even one JSON `null` is not extracted into its own sub-column. The fix for that is `STRIP_NULL_VALUES = TRUE` at load time. But JSON nulls are not on the "flatten for pruning and storage" list.
- **B. Floating-point numbers:** a native JSON type, stored efficiently.
- **D. Vectors:** VECTOR is a separate native data type, not part of this guidance.

**Remember:**

- Flatten into relational columns: **timestamps as strings, numbers as strings, arrays**.
- Snowflake extracts up to **200 elements per partition** of a VARIANT into columns. Elements with JSON nulls or mixed data types are not extracted, so queries must scan the whole JSON.

**Related notes:**

- [domain-4-performance.md: Semi-structured data (VARIANT, OBJECT, ARRAY)](domain-4-performance.md#44-data-transformation-semi-structured-data-variant-object-array): VARIANT basics, casting, how a JSON null differs from SQL NULL, and when to flatten into relational columns.
- [domain-3-loading.md: File formats](domain-3-loading.md#31-data-loading-and-unloading--file-formats): the `STRIP_NULL_VALUES` JSON option and the 128 MB VARIANT size limit.

**Docs:** [Considerations for semi-structured data stored in VARIANT](https://docs.snowflake.com/en/user-guide/semistructured-considerations)

### Q: What data type does Snowsight show for a CHARACTER(25) column?

**Question:** A table is created with a column set to a data type of CHARACTER(25). If the table is viewed in the database section of Snowsight, what data type will be shown for the column?

- A. STRING(25)
- B. TEXT(25)
- C. VARCHAR(25)
- D. CHARACTER(25)

**Answer: C**

**Why:** in Snowflake, CHAR, CHARACTER, STRING and TEXT are all just other names for **VARCHAR**. Snowflake stores the column as VARCHAR, so Snowsight, `DESCRIBE TABLE` and `SHOW COLUMNS` show **VARCHAR(25)**, whichever name you used.

```sql
CREATE TABLE demo (
    col_char      CHAR(10),
    col_char_def  CHAR,
    col_string    STRING,
    col_text      TEXT(30)
);

DESC TABLE demo;
-- col_char      VARCHAR(10)
-- col_char_def  VARCHAR(1)         <- CHAR with no length defaults to 1
-- col_string    VARCHAR(16777216)  <- VARCHAR with no length
-- col_text      VARCHAR(30)
```

**Wrong options:** A, B and D are all synonyms. You can write them in DDL, but Snowflake never displays them.

**Remember:**

- **Text synonyms** → shown as **VARCHAR**: CHAR, CHARACTER, NCHAR, STRING, TEXT, VARCHAR2, NVARCHAR, NVARCHAR2, CHAR VARYING, NCHAR VARYING.
- **Length defaults:**
  - CHAR with no length = **VARCHAR(1)**.
  - VARCHAR with no length = **16,777,216 characters**.
  - The maximum is **128 MB** (134,217,728 bytes).
- **CHAR values are not padded** with spaces, unlike standard SQL CHAR.
- **Declared length doesn't matter for cost or speed:** storage is based on the actual data, and there's no performance difference between `VARCHAR(25)` and full length.
- **Other synonyms the exam can use:**

  | You write | Snowflake stores / shows |
  |---|---|
  | DECIMAL, NUMERIC | NUMBER |
  | INT, INTEGER, BIGINT, SMALLINT, TINYINT, BYTEINT | NUMBER(38,0), and you can't set precision |
  | DOUBLE, DOUBLE PRECISION, REAL, FLOAT4, FLOAT8 | FLOAT (all 64-bit) |
  | DATETIME | TIMESTAMP_NTZ |
  | TIMESTAMP | Depends on `TIMESTAMP_TYPE_MAPPING`; default **TIMESTAMP_NTZ** |

**Related notes:**

- [domain-4-performance.md: Structured data and aggregate functions](domain-4-performance.md#44-data-transformation-structured-data-and-aggregate-functions): the data type synonyms table (CHAR/STRING/TEXT → VARCHAR, INT → NUMBER(38,0), and so on).
- [domain-3-loading.md: File formats](domain-3-loading.md#31-data-loading-and-unloading--file-formats): VARIANT and VARCHAR size limits.

**Docs:** [String and binary data types](https://docs.snowflake.com/en/sql-reference/data-types-text) · [Numeric data types](https://docs.snowflake.com/en/sql-reference/data-types-numeric) · [Date and time data types](https://docs.snowflake.com/en/sql-reference/data-types-datetime)
