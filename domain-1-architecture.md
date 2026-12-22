# SnowPro Core (COF-C03) — Domain 1.0: Snowflake AI Data Cloud Features and Architecture

**Exam weighting:** 31% (largest domain)
**Researched against:** docs.snowflake.com, December 2026. Where the docs have moved past older study material (e.g., Gen2 as default, Notebooks in Workspaces), both are noted.

## Table of contents

- [1.1 Snowflake architecture](#11-snowflake-architecture)
  - [Cloud Services layer](#11-architecture--cloud-services-layer)
  - [Compute layer](#11-architecture--compute-layer)
  - [Database Storage layer](#11-architecture--database-storage-layer)
  - [Snowflake editions](#11-architecture--snowflake-editions)
- [1.2 Interfaces and tools](#12-interfaces-and-tools)
  - [Snowsight](#12-interfaces--snowsight)
  - [Snowflake CLI](#12-interfaces--snowflake-cli)
  - [IDE integrations (VS Code extension)](#12-interfaces--ide-integrations-vs-code-extension)
- [1.3 Object hierarchy and types](#13-object-hierarchy-and-types)
  - [Organization and account objects](#13-objects--organization-and-account-objects)
  - [Database objects](#13-objects--database-objects)
  - [User-defined functions (UDFs, UDTFs, UDAFs)](#13-objects--user-defined-functions-udfs-udtfs-udafs)
  - [Session and context variables; parameter hierarchy and precedence](#13-objects--session-and-context-variables-parameter-hierarchy-and-precedence)
- [1.4 Virtual warehouses](#14-virtual-warehouses)
  - [Types (Standard Gen1/Gen2, Snowpark-optimized)](#14-warehouses--types-standard-gen1gen2-snowpark-optimized)
  - [Sizes and credits/hour](#14-warehouses--sizes-and-creditshour)
  - [Scaling policies (multi-cluster: Standard vs Economy)](#14-warehouses--scaling-policies-multi-cluster-standard-vs-economy)
  - [Configuration by use case](#14-warehouses--configuration-by-use-case)
  - [Best practices (sizing, scaling, auto-suspend/resume, workloads)](#14-warehouses--best-practices-sizing-scaling-auto-suspendresume-workloads)
- [1.5 Storage concepts](#15-storage-concepts)
  - [Micro-partitions](#15-storage--micro-partitions)
  - [Data clustering](#15-storage--data-clustering)
  - [Table types (with Time Travel / Fail-safe)](#15-storage--table-types-with-time-travel--fail-safe)
  - [View types (standard, materialized, secure)](#15-storage--view-types-standard-materialized-secure)
- [1.6 AI/ML and app development](#16-aiml-and-app-development)
  - [Snowflake Notebooks](#16-aiml--snowflake-notebooks)
  - [Streamlit in Snowflake](#16-aiml--streamlit-in-snowflake)
  - [Snowpark](#16-aiml--snowpark)
  - [Snowflake Cortex: AI SQL functions](#16-aiml--snowflake-cortex-ai-sql-functions)
  - [Cortex Search](#16-aiml--cortex-search)
  - [Cortex Analyst](#16-aiml--cortex-analyst)
  - [Snowflake ML](#16-aiml--snowflake-ml)
- [Quick-review cheat sheet](#quick-review-cheat-sheet)

---

## 1.1 Snowflake architecture

Snowflake is a **hybrid of shared-disk and shared-nothing**: one central storage layer that all compute can read (shared-disk), processed by independent MPP compute clusters (shared-nothing). It is a fully managed (SaaS) service — **cannot be installed on-premises or on a private cloud**. Three layers, each scaling independently:

```
┌──────────────────────────────────────────────┐
│ Cloud Services  (brain: auth, metadata,       │
│                  optimizer, security)         │
├──────────────────────────────────────────────┤
│ Compute         (virtual warehouses — muscle) │
├──────────────────────────────────────────────┤
│ Database Storage (compressed columnar         │
│                   micro-partitions in cloud   │
│                   object storage)             │
└──────────────────────────────────────────────┘
```

### 1.1 Architecture — Cloud Services layer

**Core idea:** The "brain" of Snowflake. It coordinates everything from login to query dispatch, runs on Snowflake-provisioned compute, and you never size or manage it.

**Key facts:**
- Services listed in the docs:
  - Authentication, security, and access control
  - Snowflake Horizon Catalog
  - Infrastructure management
  - Metadata management (incl. the `SNOWFLAKE` database and Information Schema)
  - Query parsing and optimization
  - Regulatory compliance
- **Billing rule:** cloud services credits are billed **only if daily cloud services usage exceeds 10% of daily warehouse usage** (calculated per UTC day; serverless compute is not counted toward the 10%).
- **Result cache (persisted query results)** lives here: a result is reused for **24 hours**. Each reuse resets the 24-hour clock, up to a max of **31 days** from the first run. Controlled by `USE_CACHED_RESULT` (default on; settable at account/user/session).
- Result reuse requires:
  - The query text matches exactly
  - Underlying data is unchanged
  - No non-deterministic functions (`RANDOM`, `UUID_STRING`, …)
  - The role has the needed privileges
- Metadata-only queries (e.g., `COUNT(*)`, `MIN`/`MAX` on a table) can be answered from micro-partition metadata without scanning data.

**Exam traps:**
- The query optimizer runs in Cloud Services, **not** in the warehouse.
- The result cache is in Cloud Services. The **warehouse (local disk) cache** is different: it holds table data and is **lost when the warehouse suspends**.
- Cloud services usage is not "free". It is free only up to the 10% daily adjustment.

**Docs:**
- https://docs.snowflake.com/en/user-guide/intro-key-concepts
- https://docs.snowflake.com/en/user-guide/cost-understanding-compute
- https://docs.snowflake.com/en/user-guide/querying-persisted-results

### 1.1 Architecture — Compute layer

**Core idea:** Queries run on **virtual warehouses**: clusters of compute resources you create, size, start, and stop. Each warehouse is independent and shares no compute with the others, so one team's workload doesn't slow another's.

**Key facts:**
- Warehouses run:
  - SQL
  - Snowpark code (Python, Java, Scala)
  - Apache Spark workloads via Snowpark Connect for Spark
- Billed **per second, with a 60-second minimum** each time a warehouse starts or resumes. A resize bills 1 minute of the *added* compute only.
- Warehouses bill only while running.
- **Serverless features** use Snowflake-managed compute, not your warehouses. Examples:
  - Snowpipe
  - Automatic Clustering
  - Materialized view maintenance
  - Search optimization
  - Serverless tasks

**Exam traps:**
- "Separation of storage and compute" means you can scale either one without the other, and many warehouses can read the same data at once with no contention.
- A warehouse does **not** own data. Dropping a warehouse deletes nothing in storage.

**Docs:**
- https://docs.snowflake.com/en/user-guide/intro-key-concepts
- https://docs.snowflake.com/en/user-guide/warehouses-overview

### 1.1 Architecture — Database Storage layer

**Core idea:** When you load data, Snowflake reorganizes it into its own **compressed, columnar** format, split into **micro-partitions**, and stores it in the cloud provider's object storage. Snowflake manages all of it, and you can access the data only through SQL/Snowflake, not directly in S3/Blob/GCS.

**Key facts:**
- Holds three kinds of data:
  - Structured (tables)
  - Semi-structured (JSON, Avro, Parquet, XML, etc., in `VARIANT`)
  - Unstructured (files)
- Storage is billed separately from compute. The bill is the average compressed TB/month, including Time Travel and Fail-safe bytes.
- **Exceptions to "Snowflake manages storage":**
  - Apache Iceberg tables on a customer-managed **external volume**: you store and pay for the data yourself.
  - External tables: data stays in your external stage.
- Hybrid tables (Unistore) are also storage-layer objects: row-oriented, low latency, row locking, enforced PK/FK/unique constraints.

**Exam traps:**
- Storage is shared by all warehouses (the shared-disk side of the design).
- Data is always compressed and encrypted at rest. You don't choose the compression algorithm: Snowflake picks it per column, per micro-partition.

**Docs:**
- https://docs.snowflake.com/en/user-guide/intro-key-concepts
- https://docs.snowflake.com/en/user-guide/tables-clustering-micropartitions

### 1.1 Architecture — Snowflake editions

**Core idea:** There are four editions. Each one includes everything in the edition below it. Pick by need: Enterprise for scale/governance, Business Critical for regulated or sensitive data, VPS for full isolation.

**Key facts:**

| Feature | Standard | Enterprise | Business Critical | VPS |
|---|---|---|---|---|
| Max Time Travel (permanent objects) | **1 day** | **90 days** | 90 days | 90 days |
| Fail-safe (7 days, permanent tables) | Yes | Yes | Yes | Yes |
| Multi-cluster warehouses | – | ✔ | ✔ | ✔ |
| Materialized views | – | ✔ | ✔ | ✔ |
| Column-level security (masking policies) / row access policies | – | ✔ | ✔ | ✔ |
| Search optimization service | – | ✔ | ✔ | ✔ |
| Query acceleration service | – | ✔ | ✔ | ✔ |
| Periodic rekeying of encrypted data (annual) | – | ✔ | ✔ | ✔ |
| 24-hour early access to weekly releases | – | ✔ | ✔ | ✔ |
| HIPAA/HITRUST (PHI), PCI DSS support | – | – | ✔ | ✔ |
| Tri-Secret Secure (customer-managed key + Snowflake key) | – | – | ✔ | ✔ |
| Private connectivity (AWS PrivateLink, Azure Private Link, GCP PSC) | – | – | ✔ | ✔ |
| Failover/failback (business continuity) | – | – | ✔ | ✔ |
| Separate, dedicated environment (no shared hardware with non-VPS accounts; dedicated metadata store and compute pool) | – | – | – | ✔ |

- Business Critical was formerly called "Enterprise for Sensitive Data (ESD)".

**Exam traps:**
- Multi-cluster warehouses and materialized views start at **Enterprise**, not Standard. This is classic distractor material.
- Fail-safe (7 days) exists on **all** editions. Only Time Travel *length* differs by edition.
- PrivateLink, Tri-Secret Secure, and failover/failback start at **Business Critical**.
- Database *replication* is available on all editions. *Failover/failback* (failover groups that promote a secondary) needs Business Critical.

**Docs:** https://docs.snowflake.com/en/user-guide/intro-editions

---

## 1.2 Interfaces and tools

### 1.2 Interfaces — Snowsight

**Core idea:** Snowsight is Snowflake's browser-based UI, the single place to work with data in SQL or Python and to administer the account.

**Key facts:**
- Main capabilities:
  - **Worksheets** (SQL and Snowpark Python), with charts, sharing, and folders
  - **Notebooks**
  - **Dashboards**
  - **Streamlit** app editor/preview
  - **Native Apps**
  - Data/object explorer
- Monitoring:
  - **Query History** and Query Profile
  - Copy/load history
  - Task graphs
- Admin:
  - **Cost management** and budgets
  - Users/roles
  - Trust Center (security risk monitoring)
- Sharing: publish data and apps to the **Snowflake Marketplace** and private listings.
- AI assistance: Snowflake Copilot / Cortex Code helps write SQL and explore data.
- Fail-safe storage usage is visible only to ACCOUNTADMIN, under *Admin » Cost management*.
- Recommended size for UI-only work: an **X-Small** warehouse.

**Exam traps:**
- Snowsight replaced the Classic Console as the default web UI. Expect "Snowsight" as the correct answer for web-UI questions.
- Multi-cluster max clusters can be set up to **10 in Snowsight**. Higher values need SQL.
- `GENERATION` / Gen2 settings for warehouses are **not available in Snowsight**. Use SQL.

**Docs:** https://docs.snowflake.com/en/user-guide/ui-snowsight

### 1.2 Interfaces — Snowflake CLI

**Core idea:** Snowflake CLI (command: **`snow`**) is the open-source, developer-focused command line for running SQL and for building, deploying, and managing apps. It **replaces SnowSQL**, which is now legacy.

**Key facts:**
- Covers:
  - `snow sql` for running SQL
  - Stages and objects
  - Snowpark UDFs/procedures
  - Streamlit apps
  - Native Apps
  - Notebooks
  - Snowpark Container Services
  - dbt/data pipelines
  - Project definition files, templates, and CI/CD
- Config: `~/.snowflake/config.toml`, with `[connections.<name>]` blocks. Set the default with `snow connection set-default <name>` or `default_connection_name`.
- Useful commands: `snow connection add`, `snow connection test -c <name>`.
- **SQL variable templating** in `snow sql` (pass values with `-D "name=value"`):

  | `--enable-templating` value | Syntax | Default |
  |---|---|---|
  | **STANDARD** | `<% name %>` (recommended) | **On** |
  | **LEGACY** | `&name` or `&{ name }` (SnowSQL style) | **On** |
  | JINJA | `{{ name }}` | Off |
  | ALL / NONE | All syntaxes / no templating | Off |

  - Repeating the flag (e.g., `--enable-templating JINJA --enable-templating STANDARD`) replaces the default list, so LEGACY turns off.
  - Variables from `snowflake.yml` are `<% ctx.env.<name> %>`, overridden with `--env key=value`.
- Precedence, highest to lowest:
  1. CLI flags
  2. Connection-specific env vars (`SNOWFLAKE_CONNECTIONS_<NAME>_PASSWORD`)
  3. The config file
  4. Generic env vars (`SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, …)
- Uploads deployment artifacts to stages automatically.
- **SnowSQL** (legacy): no new features. SnowSQL 1.5.x is supported through April 16, 2028.

**SQL example:**
```bash
snow sql -q "SELECT CURRENT_VERSION();" -c my_conn
```

**Exam traps:**
- "SnowSQL" vs "Snowflake CLI": for *new* development, deploying Streamlit or Native Apps from the command line, the answer is **Snowflake CLI (`snow`)**.

**Docs:**
- https://docs.snowflake.com/en/developer-guide/snowflake-cli/introduction/introduction
- https://docs.snowflake.com/en/developer-guide/snowflake-cli/connecting/configure-connections

### 1.2 Interfaces — IDE integrations (VS Code extension)

**Core idea:** The Snowflake Extension for Visual Studio Code lets you write and run Snowflake SQL, browse objects, and debug Snowpark Python, all from VS Code (also works in Cursor via Open VSX).

**Key facts:**
- Install from the VS Code Marketplace (or a `.vsix` file).
- Features:
  - Run single, selected, or all statements in a `.sql` file
  - Object Explorer: browse objects, preview up to 100 rows, view DDL, manage stage files
  - Query History (default limit 1,000)
  - Export results to CSV
- Snowpark Python features:
  - Debug stored procedures with breakpoints
  - SQL highlighting and autocomplete inside Python strings
- Native App Framework support: create from templates, deploy, and tear down (built on Snowflake CLI).
- Connections come from Snowflake `connections.toml` / `config.toml`, or from a SnowSQL config file.
- Sign-in options: password, SSO, or key pair.
- Includes an AI assistant (Cortex Code, "CoCo") to explain, fix, or rewrite SQL.
- Other IDE paths: Snowpark works from local Jupyter, VS Code, and IntelliJ via the Snowpark client libraries.

**Exam traps:**
- The VS Code extension is a **client**. Queries still run on your Snowflake warehouse, not locally.

**Docs:** https://docs.snowflake.com/en/user-guide/vscode-ext

---

## 1.3 Object hierarchy and types

### 1.3 Objects — Organization and account objects

**Core idea:** Everything sits in a containment tree: **Organization → Account → Database → Schema → schema objects**. Some objects live directly under the account (not in any database). Privileges follow the tree: to touch a table you need `USAGE` on its database **and** schema.

```
Organization
└── Account
    ├── Account-level objects:
    │   users, roles, warehouses, databases, shares,
    │   resource monitors, integrations, network policies,
    │   external volumes, compute pools, application (Native App) objects
    └── Database
        └── Schema
            └── Schema-level objects:
                tables, views, stages, file formats, sequences,
                pipes, streams, tasks, UDFs, stored procedures,
                models, dynamic tables, Cortex Search services,
                application packages, …
```

**Key facts:**
- An **organization** links all accounts owned by one business entity. It enables:
  - Account management across regions and clouds
  - Consolidated billing
  - Replication/failover
  - Usage monitoring (`ORGANIZATION_USAGE` schema)
- Organization admin role: `ORGADMIN` / `GLOBALORGADMIN`. GLOBALORGADMIN lives in the special **organization account**.
- Account identifier formats:
  - Preferred: `<orgname>-<account_name>`
  - Legacy: account locator
- A **namespace** = database.schema. Fully qualified name = `db.schema.object`. If you don't qualify a name, the session's current database/schema is used.
- Access control combines:
  - **DAC** (each object has an owner who can grant access)
  - **RBAC** (privileges → roles → users)

**Exam traps:**
- **Warehouses, users, roles, shares, resource monitors, network policies, and integrations are account-level**, not schema-level.
- An installed Native App **application object** is account-level. The provider's **application package** is a separate object.

**Docs:**
- https://docs.snowflake.com/en/user-guide/security-access-control-overview
- https://docs.snowflake.com/en/user-guide/organizations
- https://docs.snowflake.com/en/sql-reference/ddl-database

### 1.3 Objects — Database objects

**Core idea:** Schemas hold the objects you build with. Know what each one is for and its standout limitation.

**Key facts:**

| Object | What it is | Testable details |
|---|---|---|
| **Schema** | Logical grouping inside a database | All tables in a **transient** schema are transient. All schemas in a transient database are transient. |
| **Table** | Data container | Types covered in 1.5 |
| **View** | Named query | Types covered in 1.5 |
| **Stage** | Location of files for load/unload | **User** `@~`, **table** `@%t`, **named internal** `@s`, **external** (S3/GCS/Azure). User and table stages can't be altered or dropped and don't support file format options. Table stage: one table, needs OWNERSHIP, no load-time transforms. Named stages are grantable objects. |
| **File format** | Named parsing rules (CSV, JSON, Parquet, Avro, ORC, XML) | Reusable in `COPY` and stages. External tables don't inherit the stage's file format. |
| **UDF** | Function used **inside a SQL expression**; must return a value | Languages: SQL, Python, Java, JavaScript, Scala. Can't run DDL/DML. Many UDFs allowed per statement. Scalar UDF or table UDF (UDTF). |
| **Stored procedure** | Called with **`CALL`**; may return a value | Snowflake Scripting (SQL), Python, Java, JavaScript, Scala. **Can run DDL/DML**. One procedure per `CALL`. Runs as **owner's rights** (default) or **caller's rights**. |
| **Pipe** | Wraps one `COPY INTO` for **Snowpipe** continuous loading | Serverless, billed per GB loaded. `AUTO_INGEST = TRUE` uses cloud event notifications; otherwise the REST API. Load metadata kept **14 days** (bulk `COPY`: **64 days**). Can't alter the definition; recreate it. Recommended file size: ~100–250 MB compressed. No guaranteed load order. |
| **Share** | Account-level object for Secure Data Sharing | No data copied. Consumer gets **read-only** access, pays compute. Provider pays storage. Direct shares are same-region only; cross-region needs listings/auto-fulfillment. **Reader accounts** serve non-Snowflake consumers (the provider pays). |
| **Sequence** | Unique number generator | `seq.NEXTVAL`. **Gaps possible** (not gap-free). Each `NEXTVAL` in a statement gives a distinct value. No `CURRVAL`. 64-bit integers. |
| **Model** | Schema-level `MODEL` object in the Snowflake Model Registry | Versioned (up to 1,000 versions). Logged via `snowflake-ml-python` `Registry.log_model()`. `SHOW MODELS`. |
| **Application** | Snowflake Native App installed in the consumer account | Built from an **application package** (provider) with a `manifest.yml` and a setup script. Distributed via Marketplace or private listing. |
| Stream / Task | CDC change tracking / scheduled SQL | (Covered in other domains) |

**SQL example:**
```sql
CREATE FILE FORMAT my_csv
  TYPE = CSV
  SKIP_HEADER = 1;

CREATE STAGE my_stage
  FILE_FORMAT = my_csv;

CREATE SEQUENCE order_seq
  START = 1
  INCREMENT = 1;

SELECT order_seq.NEXTVAL;
```

**Exam traps:**
- UDF vs procedure:
  - Used in a `SELECT` → **UDF**
  - Needs DDL/DML or admin logic → **procedure**
- Sequences guarantee **uniqueness, not contiguity**.
- Snowpipe load history (**14 days**) vs `COPY` load metadata (**64 days**).
- A share is account-level. The objects *in* a share are database objects; for views, use **secure views**.

**Docs:**
- https://docs.snowflake.com/en/user-guide/data-load-local-file-system-create-stage
- https://docs.snowflake.com/en/developer-guide/stored-procedures-vs-udfs
- https://docs.snowflake.com/en/user-guide/data-load-snowpipe-intro
- https://docs.snowflake.com/en/user-guide/querying-sequences
- https://docs.snowflake.com/en/user-guide/data-sharing-intro
- https://docs.snowflake.com/en/developer-guide/snowflake-ml/model-registry/overview
- https://docs.snowflake.com/en/developer-guide/native-apps/native-apps-about

### 1.3 Objects — User-defined functions (UDFs, UDTFs, UDAFs)

**Core idea:** A UDF is your own function that you call **inside a SQL expression**, like a built-in function. It always returns a value and can only run queries, never DDL or DML. Snowflake has three kinds, depending on what comes back: one value per row (scalar UDF), a table (UDTF), or one value per group (UDAF).

**Key facts:**

| Kind | Returns | Called like | Languages |
|---|---|---|---|
| **Scalar UDF** | One value per input row | `SELECT my_udf(col) FROM t;` | SQL, JavaScript, Python, Java, Scala |
| **UDTF** (table function) | A table (0+ rows) per input row | `SELECT * FROM t, TABLE(my_udtf(col));` | SQL, JavaScript, Python, Java (no Scala) |
| **UDAF** (aggregate) | One value per group | `SELECT my_udaf(col) FROM t GROUP BY k;` | **Python only** |

- **Handler code:**
  - SQL and JavaScript: **inline only** (`AS $$ ... $$`).
  - Python, Java, Scala: inline **or** staged (`IMPORTS = ('@stage/file')` + `HANDLER`).
  - Python packages come from the **Snowflake Anaconda channel** (`PACKAGES = ('pandas')`). Python needs `RUNTIME_VERSION`.
- **Secure UDF** (`CREATE SECURE FUNCTION`):
  - Hides the body, imports, handler and packages from anyone who isn't granted the owning role (in `SHOW FUNCTIONS`, `DESCRIBE`, `GET_DDL`, Query Profile).
  - The optimizer **skips some optimizations** for secure UDFs, so they can be slower. Use them for privacy, not by default.
  - Check with `SHOW FUNCTIONS`: column `IS_SECURE` = `Y`/`N`.
  - Used to share logic through Secure Data Sharing. Only **SQL and JavaScript** UDFs can be shared.
- **Vectorized Python UDFs:** receive input rows in **batches as pandas DataFrames** and return a pandas Series or array. Faster when your code works on whole batches. Mark with `@vectorized(input=pandas.DataFrame)`; `max_batch_size` caps the batch size.
- **UDAF limits:** can't be used as a window function (no `OVER`), and the aggregate state is capped at 64 MB.
- **UDTF limits:** up to 500 input arguments and 500 output columns. Python UDTF handlers are classes with `process` (required) and `end_partition` (optional).
- **Overloading:** several UDFs can share a name in one schema if their argument counts or types differ.
- A UDF definition is limited to **1 MB**.
- **What a SQL UDF body can reference:** tables, views and other functions.
  - Referenced objects are accessed with the **function owner's** privileges. The caller only needs USAGE on the function.
  - An unqualified table name resolves in the **schema that contains the function**.
  - **No dynamic SQL** for object names (e.g., `IDENTIFIER(:table_name)`). Use a stored procedure instead.

**UDF vs stored procedure:**

| | UDF | Stored procedure |
|---|---|---|
| Called with | A SQL expression (`SELECT f(x)`) | `CALL p(x)` |
| Return value | **Always** returns a value | Optional (returns NULL if none) |
| DDL/DML | **No**, queries only | **Yes** |
| Per statement | Many UDFs | One procedure |

**Exam traps:**
- "Return a value inside a SELECT" → UDF. "Run DDL/DML or admin steps" → stored procedure.
- "Returns multiple rows" → UDTF, called with `TABLE(...)` in the FROM clause.
- "Custom aggregate" → UDAF, and it must be **Python**.
- Secure UDFs protect the **definition**; they are slower because of skipped optimizations.
- **External functions** call a remote service through an API integration ([Domain 3](domain-3-loading.md#33-connectors-and-integrations--api-integration-and-external-access)). They are a different way to extend Snowflake from a UDF with handler code.

**SQL example:**
```sql
-- Scalar SQL UDF
CREATE FUNCTION area_of_circle(radius FLOAT)
RETURNS FLOAT
AS
$$
    PI() * radius * radius
$$;

SELECT area_of_circle(2.0);

-- Secure UDF: definition hidden from non-owners
CREATE SECURE FUNCTION mask_email(email VARCHAR)
RETURNS VARCHAR
AS
$$
    REGEXP_REPLACE(email, '^[^@]+', '*****')
$$;
```

**Docs:**
- https://docs.snowflake.com/en/developer-guide/udf/udf-overview
- https://docs.snowflake.com/en/developer-guide/secure-udf-procedure
- https://docs.snowflake.com/en/developer-guide/udf/python/udf-python-batch
- https://docs.snowflake.com/en/developer-guide/udf/python/udf-python-aggregate-functions
- https://docs.snowflake.com/en/developer-guide/stored-procedures-vs-udfs
- https://docs.snowflake.com/en/developer-guide/udf/sql/udf-sql-introduction
- https://docs.snowflake.com/en/developer-guide/udf/sql/udf-sql-limitations

### 1.3 Objects — Session and context variables; parameter hierarchy and precedence

**Core idea:** Parameters are settings that control behaviour (timeouts, retention, time zone, …). They're set at several levels, and the **most specific level wins**: session beats user beats account, and table beats schema beats database beats account.

**Key facts:**
- **Three parameter types:**
  - **Account parameters:** set only at account level with `ALTER ACCOUNT` (e.g., `MIN_DATA_RETENTION_TIME_IN_DAYS`).
  - **Session parameters:** set at Account → User → Session (e.g., `TIMEZONE`, `QUERY_TAG`, `STATEMENT_TIMEOUT_IN_SECONDS`, `USE_CACHED_RESULT`).
  - **Object parameters:** set at Account → (Database → Schema → Table) or Account → Warehouse (e.g., `DATA_RETENTION_TIME_IN_DAYS`, `MAX_CONCURRENCY_LEVEL`).
- **Precedence:**
  - Session parameters: `ALTER SESSION` > `ALTER USER` > `ALTER ACCOUNT`.
  - Object parameters: the object's own value > parent container > account default.
- Exception: `NETWORK_POLICY`. A user-level policy overrides the account-level policy.
- View parameters with `SHOW PARAMETERS`:
  - `SHOW PARAMETERS;` shows session parameters.
  - `SHOW PARAMETERS IN DATABASE mydb;` shows object parameters.
  - `SHOW PARAMETERS IN ACCOUNT;` shows all.
- Defaults worth knowing:

| Parameter | Default |
|---|---|
| `DATA_RETENTION_TIME_IN_DAYS` | 1 |
| `MIN_DATA_RETENTION_TIME_IN_DAYS` (account only) | 0; effective retention = MAX(object value, min) |
| `MAX_DATA_EXTENSION_TIME_IN_DAYS` | 14 |
| `STATEMENT_TIMEOUT_IN_SECONDS` | 172800 (2 days) |
| `MAX_CONCURRENCY_LEVEL` (warehouse) | 8 |
| `QUERY_TAG` | none (max 2,000 chars) |
| `AUTOCOMMIT` | TRUE |

- **Session variables:**
  - Set with `SET`, read with `$name`, remove with `UNSET`, list with `SHOW VARIABLES`.
  - Private to the session and dropped when it ends.
  - String/binary values max **16 KB**.
  - Use `IDENTIFIER($var)` to use a variable as an object name.
- **Context functions** return the session context:
  - `CURRENT_USER()`, `CURRENT_ROLE()`, `CURRENT_WAREHOUSE()`, `CURRENT_DATABASE()`, `CURRENT_SCHEMA()`, `CURRENT_ACCOUNT()`, `CURRENT_REGION()`, `LAST_QUERY_ID()`
  - The current context is set with `USE ROLE`, `USE WAREHOUSE`, `USE DATABASE`, `USE SCHEMA`.

**SQL example:**
```sql
ALTER ACCOUNT SET TIMEZONE = 'UTC';
ALTER USER my_user SET TIMEZONE = 'America/Toronto';
ALTER SESSION SET TIMEZONE = 'Europe/London';  -- wins for this session

SET min_amt = 100;
SELECT order_id
FROM orders
WHERE amount > $min_amt;

SHOW PARAMETERS LIKE 'TIMEZONE' IN SESSION;
```

**Exam traps:**
- Lower (more specific) level overrides higher. A table's `DATA_RETENTION_TIME_IN_DAYS` beats the schema's.
- `MIN_DATA_RETENTION_TIME_IN_DAYS` does *not* change the object's setting. It sets a floor on the *effective* retention.
- In shared secure views, `CURRENT_ROLE()` / `CURRENT_USER()` return NULL for consumers. Use `CURRENT_ACCOUNT()`.

**Docs:**
- https://docs.snowflake.com/en/sql-reference/parameters
- https://docs.snowflake.com/en/sql-reference/session-variables

---

## 1.4 Virtual warehouses

### 1.4 Warehouses — Types (Standard Gen1/Gen2, Snowpark-optimized)

**Core idea:**
- **Standard** warehouses fit most SQL and analytics work. Gen2 is the newer, faster hardware/software generation.
- **Snowpark-optimized** warehouses give a single node much more memory, for memory-hungry Python/ML work such as training a model inside a stored procedure.

**Key facts:**

| | Standard Gen1 | Standard Gen2 | Snowpark-optimized |
|---|---|---|---|
| Purpose | General SQL/analytics | Faster analytics and data engineering (faster DML — DELETE/UPDATE/MERGE — and table scans) | Large-memory Snowpark: ML training, memory-heavy UDF/UDTF |
| Create | `RESOURCE_CONSTRAINT = STANDARD_GEN_1` or `GENERATION = '1'` | `RESOURCE_CONSTRAINT = STANDARD_GEN_2` or `GENERATION = '2'` (SQL only, not Snowsight) | `WAREHOUSE_TYPE = 'SNOWPARK-OPTIMIZED'` |
| Default? | — | **Default generation for new standard warehouses** where Gen2 is available | Default memory: `MEMORY_16X` (16x memory per node vs standard) |
| Sizes | XS–6XL | XS–4XL (**no 5XL/6XL**) | `MEMORY_1X` (16 GB) from XS. `MEMORY_16X` (256 GB) from **M** (default size **MEDIUM**). `MEMORY_64X` (1 TB, preview, AWS only) from **L**. |
| Credit rate | See table below | Higher per hour than Gen1 (see note) | Higher per hour than standard (see Consumption Table) |

- Switch between Gen1 and Gen2 (or between standard and Snowpark-optimized) with `ALTER WAREHOUSE`, while running or suspended.
  - If you convert a running warehouse, in-flight queries finish on the old resources and you're billed for both until they finish.
  - Suspend first to avoid the double charge.
- QAS is **on by default for new Gen2** warehouses (scale factor 8). Converting a Gen1 warehouse to Gen2 does not turn it on.
- Snowpark-optimized warehouses are not available as Gen2. They may take longer to start or resume.
- `WAREHOUSE_TYPE` values: `STANDARD`, `'SNOWPARK-OPTIMIZED'`, `ADAPTIVE` (newer type).

**SQL example:**
```sql
CREATE WAREHOUSE etl_wh
  WAREHOUSE_SIZE = MEDIUM
  GENERATION = '2';

CREATE WAREHOUSE ml_wh
  WAREHOUSE_TYPE = 'SNOWPARK-OPTIMIZED'
  WAREHOUSE_SIZE = MEDIUM
  RESOURCE_CONSTRAINT = MEMORY_16X;
```

**Exam traps:**
- Snowpark-optimized is for **memory**, not concurrency. Non-Snowpark SQL workloads usually don't benefit.
- Snowpark-optimized `MEMORY_16X` can't be X-Small or Small; the minimum is Medium.
- Older study material says Gen1 is the default. Current docs say **Gen2 is the default generation** where available.

**Docs:**
- https://docs.snowflake.com/en/user-guide/warehouses-gen2
- https://docs.snowflake.com/en/user-guide/warehouses-snowpark-optimized
- https://docs.snowflake.com/en/sql-reference/sql/create-warehouse

### 1.4 Warehouses — Sizes and credits/hour

**Core idea:** Each size step up **doubles** compute and credits/hour. A query that's CPU-bound and parallelizable roughly halves in runtime, so it costs about the same.

**Key facts** (Gen1 standard; per docs):

| Size | Credits/hour | Credits/second |
|---|---|---|
| X-Small | 1 | 0.0003 |
| Small | 2 | 0.0006 |
| Medium | 4 | 0.0011 |
| Large | 8 | 0.0022 |
| X-Large | 16 | 0.0044 |
| 2X-Large | 32 | 0.0089 |
| 3X-Large | 64 | 0.0178 |
| 4X-Large | 128 | 0.0356 |
| 5X-Large | 256 | 0.0711 |
| 6X-Large | 512 | 0.1422 |

- Default size is **X-Small** for both `CREATE WAREHOUSE` and Snowsight (Snowpark-optimized defaults to Medium).
- Billing: per second, **60-second minimum** on every start/resume.
- Multi-cluster cost = size rate × number of running clusters. Example: Medium (4) × 3 clusters = up to 12 credits/hour. X-Large × 10 clusters = 160 credits/hour.
- 5XL/6XL: generally available on AWS and Azure.
- Gen2 and Snowpark-optimized rates are in the *Snowflake Service Consumption Table*, not the warehouse docs page. Third-party summaries put Gen2 at about 1.35x Gen1 on AWS/GCP; this is unverified (see notes).

**Exam traps:**
- Suspending and resuming every 30 seconds still bills **60 s** per resume.
- Resizing doesn't affect running queries. Only queued and new queries use the new size.

**Docs:**
- https://docs.snowflake.com/en/user-guide/warehouses-overview
- https://docs.snowflake.com/en/user-guide/cost-understanding-compute

### 1.4 Warehouses — Scaling policies (multi-cluster: Standard vs Economy)

**Core idea:** A **multi-cluster warehouse** (Enterprise+) adds or removes whole clusters of the *same size* to handle **concurrency** (many queries queuing). The scaling policy decides how eagerly to add clusters.
- **Standard** favours performance.
- **Economy** favours saving credits.

**Key facts:**
- **Modes:**
  - **Maximized**: MIN = MAX (> 1). All clusters run whenever the warehouse runs. Static capacity.
  - **Auto-scale**: MAX > MIN. Clusters start and stop with load. Scaling policies apply only here.
- **Standard policy** (default):
  - Starts a new cluster as soon as a query queues, or when Snowflake estimates current capacity isn't enough.
  - Adds clusters one at a time when max ≤ 10 (may add several when max > 10).
  - Shuts down the least-loaded clusters after sustained low load.
- **Economy policy:**
  - Starts a new cluster only if there's enough estimated load to keep it busy for **at least 6 minutes**.
  - Marks a cluster for shutdown when it has **less than 6 minutes** of work left.
  - Accepts some queuing to save credits.
- The old "Legacy" policy has been removed. Warehouses that used it were moved to Standard.
- Defaults: `MIN_CLUSTER_COUNT = 1`, `MAX_CLUSTER_COUNT = 1`, `SCALING_POLICY = STANDARD`.
- Max clusters by size (SQL):

| Size | Max clusters |
|---|---|
| XS / S / M | 300 |
| L | 160 |
| XL | 80 |
| 2XL | 40 |
| 3XL | 20 |
| 4XL–6XL | 10 |

  Snowsight lets you pick up to 10.
- Auto-suspend/auto-resume apply to the whole multi-cluster warehouse, not to individual clusters.
- QAS is on by default for new multi-cluster warehouses (scale factor 8).

**SQL example:**
```sql
CREATE WAREHOUSE bi_wh
  WAREHOUSE_SIZE = MEDIUM
  MIN_CLUSTER_COUNT = 1
  MAX_CLUSTER_COUNT = 4
  SCALING_POLICY = ECONOMY
  AUTO_SUSPEND = 300
  AUTO_RESUME = TRUE;
```

**Exam traps:**
- Multi-cluster (scale **out**) fixes **concurrency/queuing**. It does **not** make a single slow query faster; resizing (scale **up**) does that.
- Economy = **6 minutes** rule. Standard = start immediately on queuing.
- Multi-cluster requires **Enterprise Edition or higher**.

**Docs:** https://docs.snowflake.com/en/user-guide/warehouses-multicluster

### 1.4 Warehouses — Configuration by use case

**Core idea:** Separate workloads onto separate warehouses, and size each one for its *type* of work. Data loading cares about file count and size. BI cares about concurrency. Ad-hoc work cares about elasticity and suspending fast.

**Key facts:**

| Use case | Typical config | Why |
|---|---|---|
| **Ad-hoc / exploration / testing** | XS–M, single cluster, short auto-suspend (e.g., 60–300 s), auto-resume on | Bursty, unpredictable usage. Small-scale testing usually fits XS/S/M. |
| **Data loading (COPY)** | Small–Large; dedicated warehouse | File **count and size** matter more than warehouse size. Bigger only helps when loading hundreds or thousands of files at once. Snowpipe is serverless (no warehouse). |
| **BI / reporting (many users)** | Multi-cluster, Auto-scale, Standard policy; size for typical query complexity | Handles concurrency spikes without queuing. Keeps the warehouse cache warm with a longer auto-suspend. |
| **Large / complex transformations** | L–2XL (Gen2 is a good fit for DML-heavy work) | Scale **up** for big joins and scans. Large-scale production is often more cost-effective at L/XL/2XL. |
| **ML training / memory-heavy Python** | Snowpark-optimized | Single-node memory up to 256 GB (1 TB preview) |
| **Snowsight UI only** | X-Small | Sufficient for UI/browsing |

**Exam traps:**
- "Many concurrent BI users and queries are queuing" → **multi-cluster (scale out)**.
- "One complex query is slow or spilling" → **larger size (scale up)**.
- Load performance → split files (Snowpipe ~100–250 MB compressed), rather than just upsizing the warehouse.

**Docs:**
- https://docs.snowflake.com/en/user-guide/warehouses-considerations
- https://docs.snowflake.com/en/user-guide/warehouses-overview

### 1.4 Warehouses — Best practices (sizing, scaling, auto-suspend/resume, workloads)

**Core idea:**
- Scale **up** for complex queries.
- Scale **out** for concurrency.
- Suspend quickly when idle, balancing that against losing the warm cache.
- Give different teams and workloads their own warehouses so they don't compete and you can track their costs.

**Key facts:**
- **Auto-suspend:**
  - `CREATE WAREHOUSE` default: **600 s (10 min)**. Recommended: low, e.g., **5–10 minutes or less**, matched to gaps in the workload.
  - `0` or `NULL` = never suspend (not recommended).
  - The suspend check runs about every **30 s**, so values under 30 or not multiples of 30 may not behave as expected.
  - Don't set the timeout below the natural gaps between queries. With 2–3 min gaps and a 1–2 min timeout, you pay the 60 s minimum on every resume.
- **Auto-resume:** default `TRUE`. Disable it only if you want manual control over cost and access.
- Other `CREATE WAREHOUSE` defaults: `INITIALLY_SUSPENDED = FALSE`, `MAX_CONCURRENCY_LEVEL = 8`.
- **Cache trade-off:** suspending clears the warehouse's local data cache. Shrinking a running warehouse drops the cache tied to the removed resources.
- **Testing sizes:** run the same representative queries (ideally ones that finish in ≤ 5–10 min) on several sizes and compare. Bigger isn't always faster for small queries.
- **Multi-cluster guidance:** start with Auto-scale, MIN = 1, MAX = 2–3, then raise. Raise MIN only for high availability.
- **Workload isolation:**
  - Separate warehouses per team or workload (ETL vs BI vs data science) for isolation and cost attribution.
  - Group similar-complexity queries on the same warehouse.
- Queuing controls: `STATEMENT_QUEUED_TIMEOUT_IN_SECONDS`, `STATEMENT_TIMEOUT_IN_SECONDS`. Resource monitors cap warehouse credit usage (but not serverless usage like MV maintenance).

**SQL example:**
```sql
ALTER WAREHOUSE adhoc_wh SET
  WAREHOUSE_SIZE = LARGE
  AUTO_SUSPEND = 120;

ALTER WAREHOUSE adhoc_wh SUSPEND;
ALTER WAREHOUSE adhoc_wh RESUME;
```

**Exam traps:**
- Resizing is not a concurrency fix, and multi-cluster is not a fix for a single slow query.
- Don't set `AUTO_SUSPEND` too low on BI warehouses. You lose the cache and pay repeated 60 s minimums.

**Docs:**
- https://docs.snowflake.com/en/user-guide/warehouses-considerations
- https://docs.snowflake.com/en/sql-reference/sql/create-warehouse

---

## 1.5 Storage concepts

### 1.5 Storage — Micro-partitions

**Core idea:** Snowflake automatically splits every table into small, immutable, compressed, columnar files called micro-partitions, in insertion/load order. It keeps metadata (min/max per column, etc.) on each one, so queries can **prune**, i.e. skip micro-partitions that can't match the filter.

**Key facts:**
- Each micro-partition holds **50–500 MB of uncompressed data**. It is smaller on disk because it's compressed.
- Partitioning is automatic. You never define partitions.
- Metadata per micro-partition:
  - Value **range (min/max) for each column**
  - **Number of distinct values**
  - Extra optimization properties
- Columnar storage: queries read only the referenced columns. Compression is chosen automatically per column.
- Micro-partitions are immutable. DML writes new micro-partitions, and the old ones are kept for Time Travel and Fail-safe.
- Some operations are metadata-only (e.g., deleting all rows).
- Dropping a column does **not** rewrite micro-partitions. The data stays in storage.
- Pruning also works on semi-structured columns. Predicates with a **subquery** are not used for pruning.

**Exam traps:**
- 50–500 MB is the **uncompressed** size.
- No user-defined partitions or indexes. Pruning comes from metadata (plus clustering and search optimization).

**Docs:** https://docs.snowflake.com/en/user-guide/tables-clustering-micropartitions

### 1.5 Storage — Data clustering

**Core idea:** "Clustering" means how well rows with similar values sit together in the same micro-partitions. Good clustering means better pruning. For very large tables whose natural load order no longer matches query filters, you can define a **clustering key**, and **Automatic Clustering** (serverless, paid in credits) reorganizes the data in the background.

**Key facts:**
- **Clustering depth:** the average depth of overlapping micro-partitions for given columns.
  - Value is ≥ 1; **smaller = better clustered**.
  - An empty table has depth 0.
  - "Constant" micro-partitions don't overlap with anything and can't be improved.
- Monitoring functions: `SYSTEM$CLUSTERING_INFORMATION` (includes depth) and `SYSTEM$CLUSTERING_DEPTH`.
- When a clustering key makes sense:
  - **Multi-terabyte** tables with many micro-partitions
  - Selective or sorting queries that mostly filter on the same columns
  - Tables queried often and changed rarely
- Key design:
  - Max **3–4 columns/expressions**.
  - Prioritize columns in selective filters, then join columns.
  - Order multi-column keys from **lowest to highest cardinality**.
  - Avoid very low cardinality (boolean) and very high cardinality (raw timestamps). Use expressions instead, e.g. `TO_DATE(ts)`.
- Reclustering consumes credits and adds storage, because rewritten micro-partitions go into Time Travel and Fail-safe.
- Behaviour with other operations:
  - Cloning keeps the key, but Automatic Clustering is suspended on the clone.
  - CTAS does **not** copy the key.
  - Hybrid tables and external tables can't have clustering keys.
- Newer options: `CLUSTER BY AUTO` (Snowflake picks the key) and Optima Clustering.

**SQL example:**
```sql
ALTER TABLE sales CLUSTER BY (TO_DATE(sold_at), region);

SELECT SYSTEM$CLUSTERING_INFORMATION('sales', '(TO_DATE(sold_at), region)');

ALTER TABLE sales DROP CLUSTERING KEY;
```

**Exam traps:**
- Clustering keys are **not** for every table. They cost credits, so use them only on large tables where pruning clearly suffers.
- Lower clustering depth is better.
- Automatic Clustering is serverless. It doesn't use your warehouse.

**Docs:**
- https://docs.snowflake.com/en/user-guide/tables-clustering-keys
- https://docs.snowflake.com/en/user-guide/tables-clustering-micropartitions

### 1.5 Storage — Table types (with Time Travel / Fail-safe)

**Core idea:**
- **Permanent** tables get the full protection: Time Travel plus 7-day Fail-safe.
- **Transient** and **temporary** tables trade protection for lower storage cost: no Fail-safe, Time Travel of 1 day at most.
- **Iceberg** and **external** tables keep data in open formats or in your own cloud storage.
- **Dynamic** tables are declarative, auto-refreshing pipeline tables.

**Key facts:**

| Type | Persistence / visibility | Time Travel | Fail-safe | Notes |
|---|---|---|---|---|
| **Permanent** (default) | Until dropped | Standard: 0–1 day. **Enterprise+: 0–90 days**. Default 1. | **7 days** | Full protection |
| **Transient** | Until dropped; visible to all users with privileges | **0 or 1 day** (default 1) | **0** | Cheaper for re-creatable data. Can't convert to another type. |
| **Temporary** | **Session only**; invisible to other sessions; purged at session end | 0 or 1 day (ends at session end) | **0** | Can share a name with a permanent table in the same schema and **hides** it within the session. Can't convert to another type. |
| **Apache Iceberg** | Until dropped; data in Parquet + Iceberg metadata | Supported (Snowflake-managed). With an external catalog, only snapshots after creation (refresh before they expire). | Only on **Snowflake storage**. **Not** on customer-managed external volumes. | Storage: an **external volume** (your S3/GCS/Azure, billed by your cloud provider) or Snowflake-managed storage. Catalog: Snowflake (full read/write) or external via catalog integration (e.g., Glue, Polaris/Open Catalog, REST). No temporary Iceberg tables. |
| **External** | Metadata in Snowflake; files in an external stage | **Not supported** | Not applicable (data is yours) | **Read-only** (no DML). `VALUE` VARIANT column plus `METADATA$FILENAME`. Slower than native tables; can be sped up with materialized views (Enterprise). `AUTO_REFRESH` via event notifications (default TRUE). No cloning or clustering. |
| **Dynamic** | Until dropped; materialized result of a query | Like regular tables (permanent: up to 90 days on Enterprise; transient: 0–1) | 7 days if permanent. 0 if `TRANSIENT`. | `TARGET_LAG` (min **60 seconds**, or `DOWNSTREAM`). `WAREHOUSE` required. `REFRESH_MODE` AUTO (default) / FULL / INCREMENTAL / ADAPTIVE. `INITIALIZE` = ON_CREATE (default) / ON_SCHEDULE. |
| Hybrid | Row-store for transactional (Unistore) work | — | — | Enforced PK/FK; no clustering keys |

- **Clone rules:**
  - Permanent → can be cloned to permanent, transient, or temporary.
  - Transient/temporary → can be cloned only to transient or temporary.
- Fail-safe is **not configurable**. Only **Snowflake Support** can recover data from it (best effort, hours to days). Recovery is billed as serverless compute.
- Retention changes:
  - Increasing retention extends data already in Time Travel.
  - Decreasing it pushes older data into Fail-safe (permanent tables) or deletes it (transient tables).
- `UNDROP TABLE | SCHEMA | DATABASE`:
  - Restores the most recent version.
  - Fails if an object with the same name exists.
  - Objects dropped with retention 0 can't be restored.

**SQL example:**
```sql
CREATE TRANSIENT TABLE stg_events (id INT, payload VARIANT);

CREATE TEMPORARY TABLE tmp_calc AS
SELECT id
FROM stg_events;

SELECT id
FROM orders AT (OFFSET => -60*5);  -- 5 minutes ago

CREATE DYNAMIC TABLE daily_sales
  TARGET_LAG = '1 hour'
  WAREHOUSE = transform_wh
AS
SELECT
    sale_date,
    SUM(amount) AS total_amount
FROM sales
GROUP BY sale_date;
```

**Exam traps:**
- Transient and temporary tables: **max 1 day** Time Travel even on Enterprise, and **no Fail-safe**.
- Fail-safe is **not** self-service. You can't query it; that's what Time Travel is for.
- Total protection for a permanent Enterprise table = up to 90 days of Time Travel **+ 7** days of Fail-safe.
- External tables are read-only and have no Time Travel. Iceberg tables on external volumes have no Fail-safe.
- Dynamic tables need a **warehouse**, and the minimum `TARGET_LAG` is **60 s**.

**Docs:**
- https://docs.snowflake.com/en/user-guide/tables-temp-transient
- https://docs.snowflake.com/en/user-guide/data-time-travel
- https://docs.snowflake.com/en/user-guide/data-failsafe
- https://docs.snowflake.com/en/user-guide/tables-iceberg
- https://docs.snowflake.com/en/user-guide/tables-external-intro
- https://docs.snowflake.com/en/sql-reference/sql/create-external-table
- https://docs.snowflake.com/en/user-guide/dynamic-tables-about
- https://docs.snowflake.com/en/sql-reference/sql/create-dynamic-table

### 1.5 Storage — View types (standard, materialized, secure)

**Core idea:**
- A **standard view** is a stored, named SQL query. It holds no data: Snowflake runs the query against the base tables each time you select from the view, so results always reflect the current data.
- A **materialized view** stores precomputed results that Snowflake keeps current in the background, which is faster but costs storage and credits.
- A **secure view** (either kind) hides its definition and blocks optimizations that could leak data. Use it for privacy and sharing.

**Key facts:**

| | Standard (non-materialized) | Materialized (MV) | Secure (`SECURE` keyword) |
|---|---|---|---|
| Stores results | No | Yes | Depends on whether standard or MV |
| Edition | All | **Enterprise+** | All |
| Cost | Query compute only | Storage + **serverless maintenance** credits (not controllable by resource monitors) | May run slower (optimizations bypassed) |
| Restrictions | Few | **Single table only** (no joins, incl. self-joins). No UDFs, window functions, HAVING, ORDER BY, LIMIT, nested subqueries, set operators, or non-deterministic functions (e.g., CURRENT_TIMESTAMP). Can't query other views or dynamic/hybrid tables. | Definition visible only to the owner role (hidden in SHOW VIEWS / GET_DDL for others) |

- All views are **read-only**: no DML.
- A view's definition can't be changed with `ALTER VIEW`; recreate it. (`ALTER` can only set or unset SECURE, rename, etc.)
- **Materialized view details:**
  - Always current: if maintenance lags, Snowflake reads the newer base-table data.
  - The **optimizer can automatically rewrite** base-table queries to use an MV.
  - An MV can have its own clustering key.
  - No Time Travel queries on MVs. MVs can't be cloned directly; they're included in a schema/database clone.
  - Use an MV when results are queried often, change rarely, and are expensive to compute.
- **Secure views:**
  - Check with the `IS_SECURE` column (INFORMATION_SCHEMA.VIEWS) or `SHOW VIEWS`.
  - Used for data sharing. In shared views, use `CURRENT_ACCOUNT()` for row filtering.
- Recursive views (standard only): `CREATE RECURSIVE VIEW` or a recursive CTE.

**SQL example:**
```sql
CREATE SECURE VIEW sales_v AS
SELECT
    region,
    amount
FROM sales
WHERE region = 'CA';

CREATE MATERIALIZED VIEW sales_by_region_mv AS
SELECT
    region,
    SUM(amount) AS total_amount
FROM sales
GROUP BY region;
```

**Exam traps:**
- MV = single table, no joins, Enterprise+, serverless maintenance.
- Secure = privacy over performance. It's about hiding the definition and data, not speed.
- "Share a view with another account" → it must be a **secure** view.

**Docs:**
- https://docs.snowflake.com/en/user-guide/views-introduction
- https://docs.snowflake.com/en/user-guide/views-materialized
- https://docs.snowflake.com/en/user-guide/views-secure

---

## 1.6 AI/ML and app development

### 1.6 AI/ML — Snowflake Notebooks

**Core idea:** Snowflake Notebooks are cell-based notebooks in Snowsight for SQL, Python, and Markdown. Use them for data exploration, data engineering, and ML without moving data out of Snowflake. The newer **Notebooks in Workspaces** (GA Feb 2026) are Jupyter-compatible and run on Container Runtime. The original version is now called "Legacy Notebooks".

**Key facts:**
- Cell types: **SQL, Python, Markdown**. SQL cell results can be referenced from Python cells, and vice versa.
- **Runtimes:**
  - **Warehouse Runtime:** the kernel runs on a warehouse. Packages come from the Snowflake Anaconda channel or a stage.
  - **Container Runtime:** runs on a **Snowpark Container Services compute pool**, **CPU or GPU**. Preinstalled ML packages; add more with pip.
  - In both runtimes, SQL and Snowpark queries execute on a warehouse.
- Other features:
  - Git integration
  - Scheduling notebooks as tasks
  - Visualizations with Streamlit, Altair, Matplotlib, and seaborn
- Notebooks are governed by RBAC. Ownership is needed to edit.
- New accounts created after April 2026 can't create Legacy Notebooks.

**Exam traps:**
- GPU / distributed ML training in a notebook → **Container Runtime**, not Warehouse Runtime.

**Docs:** https://docs.snowflake.com/en/user-guide/ui-snowsight/notebooks

### 1.6 AI/ML — Streamlit in Snowflake

**Core idea:** Build and host interactive Python data apps (Streamlit) directly in Snowflake. Data never leaves the platform, apps are secured by RBAC, and Snowflake manages the infrastructure.

**Key facts:**
- Create apps through Snowsight (side-by-side editor and preview), SQL (`CREATE STREAMLIT`), or **Snowflake CLI**.
- An app is a Snowflake object that stores the source code and environment config. Access is via RBAC.
- Apps run with **owner's rights** by default.
- Two runtimes:

| | Warehouse runtime | Container runtime |
|---|---|---|
| Compute | Warehouse runs app code and queries | Compute pool runs app code; warehouse runs queries |
| Instance | **Separate instance per viewer** | **One shared instance** for all viewers (caching works) |
| Packages | Snowflake Conda channel (`environment.yml`) | **PyPI** (`requirements.txt` / `pyproject.toml`) |
| Python | 3.9–3.11 | 3.11 |
| Cost | Warehouse time | Usually cheaper for frequently used apps |

- Integrates with Snowpark, UDFs, stored procedures, and the Native App Framework (as an app UI).

**Exam traps:**
- Streamlit in Snowflake apps run with the **owner's** privileges by default, not the viewer's.

**Docs:**
- https://docs.snowflake.com/en/developer-guide/streamlit/about-streamlit
- https://docs.snowflake.com/en/developer-guide/streamlit/app-development/runtime-environments

### 1.6 AI/ML — Snowpark

**Core idea:** Snowpark lets you write data pipelines and ML code in **Python, Java, or Scala** using a DataFrame API. It **pushes all the work down into Snowflake** to run as SQL or server-side code, so data never moves to your laptop and you need no separate Spark cluster.

**Key facts:**
- **Lazy evaluation:** DataFrame operations build a query. Nothing runs until an action (`collect()`, `show()`, `save_as_table()`).
- Write UDFs, UDTFs, and stored procedures in the same language. Python packages come from the Snowflake Anaconda channel.
- Execution happens on warehouses. Use **Snowpark-optimized** warehouses for memory-heavy work.
- Related:
  - **Snowpark Container Services** (SPCS): runs containers on compute pools
  - **Snowpark Connect for Spark**: runs Spark code on Snowflake
  - **pandas on Snowflake**: the pandas API, pushed down
- Works from any IDE (Jupyter, VS Code, IntelliJ) or from Snowsight worksheets and notebooks.

**SQL/Python example:**
```python
df = session.table("ORDERS").filter(col("AMOUNT") > 100).group_by("REGION").count()
df.show()  # SQL generated and executed in Snowflake here
```

**Exam traps:**
- Snowpark runs **inside Snowflake compute**. It does not pull the data to the client.
- Its languages are Python, Java, and Scala. JavaScript is for UDFs and procedures, not a Snowpark DataFrame language.

**Docs:** https://docs.snowflake.com/en/developer-guide/snowpark/index

### 1.6 AI/ML — Snowflake Cortex: AI SQL functions

**Core idea:** Cortex AI functions (also called "AISQL") let you call LLMs and other AI models **straight from SQL**, for completion, classification, extraction, summarization, translation, and more. The models are hosted inside the Snowflake security perimeter, so data doesn't go to an outside API.

**Key facts:**

| Function | What it does |
|---|---|
| `AI_COMPLETE` | General LLM completion (text or image). Choose the model. |
| `AI_CLASSIFY` | Classify text or images into your categories |
| `AI_FILTER` | Returns TRUE/FALSE; use in `WHERE` or `JOIN … ON` |
| `AI_AGG` / `AI_SUMMARIZE_AGG` | Insight or summary **across many rows** (not limited by context window) |
| `AI_EMBED` / `AI_MULTI_EMBED` | Embedding vectors (text, image; multi: + audio/video) |
| `AI_SIMILARITY` | Embedding similarity of two inputs |
| `AI_EXTRACT` | Extract fields from text, images, or documents |
| `AI_SENTIMENT` | Sentiment |
| `AI_SUMMARIZE` | Summarize text, images, or docs |
| `AI_TRANSLATE` | Translate |
| `AI_PARSE_DOCUMENT` | OCR or LAYOUT text extraction from staged documents |
| `AI_TRANSCRIBE` | Audio/video → text with timestamps and speakers |
| `AI_REDACT` | Redact PII |
| Helpers | `TO_FILE` (reference a staged file), `AI_COUNT_TOKENS`, `PROMPT` |

- Older names under `SNOWFLAKE.CORTEX.*` (`COMPLETE`, `SUMMARIZE`, `SENTIMENT`, `TRANSLATE`, …) are legacy; there's a migration guide to the `AI_*` names.
- Privileges: the `USE AI FUNCTIONS` account privilege, plus the database role `SNOWFLAKE.CORTEX_USER` (or `AI_FUNCTIONS_USER`).
- Models from OpenAI, Anthropic, Meta, Mistral, DeepSeek, and xAI, all running inside Snowflake. Availability is regional.
- `CORTEX_ENABLED_CROSS_REGION` (account parameter, **ACCOUNTADMIN only**) allows inference in other regions.
  - Data stays stored in your region.
  - No egress charges.
  - Credits are charged to the requesting region.
- Billing is by **tokens** (input + output, for most functions), plus warehouse time for the query.

**SQL example:**
```sql
SELECT
    review_id,
    AI_SENTIMENT(review_text) AS sentiment,
    AI_CLASSIFY(review_text, ['billing', 'shipping', 'product']) AS topic
FROM reviews
WHERE AI_FILTER(PROMPT('Is this review a complaint? {0}', review_text))
LIMIT 100;
```

**Exam traps:**
- Cortex AI functions are **SQL functions** used in SELECT and WHERE. No model deployment needed.
- Access is gated by the `CORTEX_USER` database role.

**Docs:**
- https://docs.snowflake.com/en/user-guide/snowflake-cortex/aisql
- https://docs.snowflake.com/en/user-guide/snowflake-cortex/cross-region-inference

### 1.6 AI/ML — Cortex Search

**Core idea:** A managed **hybrid search** service over your text: vector (semantic) plus keyword search, with reranking. It's mainly used as the retrieval step for **RAG** chatbots, enterprise search, and Cortex Agents. Snowflake handles embeddings, indexing, and refresh.

**Key facts:**
- Created with `CREATE CORTEX SEARCH SERVICE … ON <text_col> ATTRIBUTES <filter_cols> WAREHOUSE = … TARGET_LAG = … [EMBEDDING_MODEL = …] AS <query>`.
  - Default embedding model: `snowflake-arctic-embed-m-v1.5`.
  - Recommended warehouse for refresh: dedicated, **no larger than MEDIUM**.
- Refresh uses the dynamic-table refresh model (`TARGET_LAG`). Incremental refresh is supported.
- Query options:
  - Python API
  - REST API
  - `SNOWFLAKE.CORTEX.SEARCH_PREVIEW` in SQL (for testing)
- Querying needs `USAGE` on the service, its schema, and its database.
- Costs:
  - Warehouse time for refreshes
  - Embedding tokens (changed rows only)
  - **Serving cost per GB/month of indexed data, charged even when idle**
  - Storage
- Default throughput limits: 20 QPS per service, 140 QPS per account.
- Services can't be cloned.

**Exam traps:**
- Cortex **Search** is for **unstructured text** retrieval (RAG). Cortex **Analyst** is for **structured** data (text-to-SQL).

**Docs:** https://docs.snowflake.com/en/user-guide/snowflake-cortex/cortex-search/cortex-search-overview

### 1.6 AI/ML — Cortex Analyst

**Core idea:** A fully managed, LLM-powered **text-to-SQL** service. Business users ask questions in natural language about **structured** tables, and Cortex Analyst generates and runs SQL, guided by a **semantic model** that explains your business terms.

**Key facts:**
- The semantic layer: **semantic views** (schema-level objects defining tables, dimensions, facts, metrics, and relationships) are recommended. Legacy: a **YAML semantic model file on a stage**.
- API-first: a **REST API**, with multi-turn conversations via `messages`. Often wrapped in a Streamlit app or Slack/Teams. Snowflake now recommends **Cortex Agents** (a superset of its capabilities).
- Generated SQL runs on **your warehouse**, so warehouse cost is added on top.
- Billing: **per message** (only successful HTTP 200 responses count).
- Privileges:
  - `CORTEX_USER` or `CORTEX_ANALYST_USER` database role
  - `SELECT` on the tables
  - Read access to the stage holding the YAML

**Exam traps:**
- Analyst = structured data plus a semantic model, producing SQL. Search = unstructured text producing retrieved passages.

**Docs:** https://docs.snowflake.com/en/user-guide/snowflake-cortex/cortex-analyst

### 1.6 AI/ML — Snowflake ML

**Core idea:** Snowflake ML is an end-to-end ML platform inside Snowflake: features, training, registry, serving, and monitoring, all on governed data. It's mostly used from Python via the `snowflake-ml-python` package.

**Key facts:**
- **Feature Store:** define, manage, and serve features (batch plus low-latency online). Reduces training/serving skew.
- **Container Runtime:** a preconfigured CPU/GPU ML environment (PyTorch, XGBoost, scikit-learn) for distributed training and hyperparameter tuning. Used from Notebooks and ML Jobs.
- **ML Jobs:** dispatch training code from any IDE to Container Runtime.
- **Experiments:** track runs and metrics and compare models.
- **Model Registry:**
  - Models are schema-level **`MODEL`** objects with versions; `log_model()` creates them.
  - Supports scikit-learn, XGBoost, LightGBM, PyTorch, TensorFlow, Hugging Face, MLflow, and custom models.
  - Inference runs on a warehouse or is **served on SPCS** (GPU, online/batch).
- **ML Observability:** monitor performance and drift. Explainability via Shapley values.
- **ML Lineage:** trace data → features → datasets → models.
- **ML Functions** (SQL, no ML expertise needed): `FORECAST`, `ANOMALY_DETECTION`, classification, Top Insights. Models from ML Functions don't appear in the Model Registry.

**Exam traps:**
- Model Registry models are **schema-level objects** (`SHOW MODELS`), governed by RBAC like tables.
- Large single-node training → Snowpark-optimized warehouse. GPU or distributed training → Container Runtime (SPCS compute pool).

**Docs:**
- https://docs.snowflake.com/en/developer-guide/snowflake-ml/overview
- https://docs.snowflake.com/en/developer-guide/snowflake-ml/model-registry/overview

---

## Quick-review cheat sheet

1. **Three layers:** Cloud Services (auth, metadata, optimizer, result cache) · Compute (virtual warehouses) · Storage (compressed columnar micro-partitions). Hybrid shared-disk/shared-nothing; SaaS only, no on-prem.
2. **Cloud services billing:** charged only when daily usage exceeds **10%** of daily warehouse credits.
3. **Result cache:** **24 h**, reset on each reuse, up to **31 days**. The warehouse cache is lost on suspend.
4. **Editions:**
   - Enterprise adds multi-cluster warehouses, materialized views, 90-day Time Travel, column/row security, search optimization, QAS.
   - Business Critical adds HIPAA/PCI, Tri-Secret Secure, PrivateLink, failover/failback.
   - VPS adds total isolation.
5. **Warehouse credits/hour:** XS 1 → S 2 → M 4 → L 8 → XL 16 → 2XL 32 → 3XL 64 → 4XL 128 → 5XL 256 → 6XL 512. Per-second billing, **60 s minimum** per resume.
6. **CREATE WAREHOUSE defaults:**
   - Size **XS** (Snowpark-optimized: **M**)
   - `AUTO_SUSPEND` **600 s**, `AUTO_RESUME` TRUE
   - MIN/MAX clusters 1, policy STANDARD
   - `MAX_CONCURRENCY_LEVEL` 8
7. **Scale up vs out:** a bigger size helps complex or slow queries. Multi-cluster (Enterprise+) helps concurrency and queuing.
8. **Scaling policies:** Standard starts a cluster as soon as queries queue. Economy waits until there's ≥ **6 min** of work and shuts down a cluster with < 6 min of work left.
9. **Snowpark-optimized:** **16x** memory per node (`MEMORY_16X` default, 256 GB). For ML training and memory-heavy UDFs. Gen2 is the default standard generation (no 5XL/6XL).
10. **Micro-partitions:** **50–500 MB uncompressed**, immutable, columnar. Min/max and distinct-count metadata enable pruning.
11. **Clustering:** lower depth is better. Keys only for multi-TB tables, ≤ **3–4** columns, ordered low → high cardinality. Automatic Clustering is serverless and costs credits.
12. **Table types:**
    - Permanent: Time Travel 0–90 days (Enterprise+), Fail-safe **7**.
    - Transient: Time Travel 0–1, Fail-safe **0**.
    - Temporary: session-only, Time Travel 0–1, Fail-safe 0.
    - External: read-only, no Time Travel.
    - Dynamic: `TARGET_LAG` ≥ 60 s, needs a warehouse.
13. **Fail-safe:** 7 days, not configurable, recovery by **Snowflake Support only**. Default `DATA_RETENTION_TIME_IN_DAYS` = 1.
14. **Views:**
    - Materialized views: Enterprise+, **single table / no joins**, serverless maintenance.
    - Secure views: hidden definition, slower, required for sharing views.
    - Views can't be ALTERed to change the definition.
15. **Parameter precedence:**
    - Session > User > Account.
    - Table > Schema > Database > Account for object parameters.
    - Exception: a user-level `NETWORK_POLICY` overrides the account-level one.
16. **Stages:** user `@~`, table `@%t` (can't alter/drop; no file format), named `@s`, external. Snowpipe metadata **14 days** vs COPY **64 days**.
17. **UDF vs procedure:** UDF goes in a SELECT expression and always returns a value. A procedure is `CALL`ed and can run DDL/DML. UDTF returns a table (`TABLE(...)` in FROM). UDAF is Python-only. Secure UDFs hide the definition but skip some optimizations. Sequences are unique but can have **gaps**.
18. **Tools:**
    - Snowflake CLI (`snow`, `config.toml`) replaces legacy SnowSQL.
    - The VS Code extension runs SQL and debugs Snowpark.
    - Snowsight is the web UI.
19. **Cortex:**
    - AI functions (`AI_COMPLETE`, `AI_CLASSIFY`, `AI_FILTER`, …) are SQL functions billed in tokens and need `SNOWFLAKE.CORTEX_USER`.
    - **Search** = hybrid vector/keyword search over text for RAG.
    - **Analyst** = text-to-SQL over structured data via a semantic view/model, billed per message.
20. **Streamlit and Notebooks:**
    - Streamlit in Snowflake runs with owner's rights. Warehouse runtime = instance per viewer; container runtime = shared instance with PyPI.
    - Notebooks: Warehouse Runtime vs Container Runtime (CPU/GPU on SPCS).

---

### Notes on verification

- Gen2 and Snowpark-optimized **credit rates** aren't on the docs pages; they're only in the Service Consumption Table PDF. The ~1.35x figure for Gen2 on AWS comes from a secondary source.
- Current docs say Gen2 is the default generation (`GENERATION = '2'`). The CREATE WAREHOUSE page also says the standard `RESOURCE_CONSTRAINT` default "depends on region and org creation date". Older exam material may assume Gen1.
