# SnowPro Core (COF-C03): Domain 4.0, Performance Optimization, Querying, and Transformation

**Exam weighting:** 21%
**Sources:** Official Snowflake docs (docs.snowflake.com), checked December 2026. Each section links the pages it is based on.
**Legend:** facts marked **(unverified)** are common study-guide claims that I could not confirm on an official docs page.

## Table of contents

- [4.1 Evaluate query performance](#41-evaluate-query-performance)
  - [Query Profile and performance tuning](#41-evaluate-query-performance-query-profile-and-performance-tuning)
  - [Query Insights](#41-evaluate-query-performance-query-insights)
  - [ACCOUNT_USAGE QUERY_HISTORY](#41-evaluate-query-performance-account_usage-query_history)
  - [ACCOUNT_USAGE QUERY_ATTRIBUTION_HISTORY](#41-evaluate-query-performance-account_usage-query_attribution_history)
  - [Workload management best practices](#41-evaluate-query-performance-workload-management-best-practices)
- [4.2 Optimize query performance](#42-optimize-query-performance)
  - [Query Acceleration Service (QAS)](#42-optimize-query-performance-query-acceleration-service-qas)
  - [Search Optimization Service (SOS)](#42-optimize-query-performance-search-optimization-service-sos)
  - [Clustering keys and Automatic Clustering](#42-optimize-query-performance-clustering-keys-and-automatic-clustering)
  - [Materialized views (MVs)](#42-optimize-query-performance-materialized-views-mvs)
  - [Comparison table: QAS vs SOS vs clustering vs MVs](#42-comparison-table-qas-vs-sos-vs-clustering-vs-mvs)
- [4.3 Snowflake caching](#43-snowflake-caching)
  - [Where each cache lives](#where-each-cache-lives)
  - [Query result cache](#43-snowflake-caching-query-result-cache)
  - [Metadata cache](#43-snowflake-caching-metadata-cache)
  - [Warehouse (local disk) cache](#43-snowflake-caching-warehouse-local-disk-cache)
- [4.4 Data transformation](#44-data-transformation)
  - [Structured data and aggregate functions](#44-data-transformation-structured-data-and-aggregate-functions)
  - [Semi-structured data (VARIANT, OBJECT, ARRAY)](#44-data-transformation-semi-structured-data-variant-object-array)
  - [Unstructured data (directory tables and file URLs)](#44-data-transformation-unstructured-data-directory-tables-and-file-urls)
  - [Window functions and QUALIFY](#44-data-transformation-window-functions-and-qualify)
  - [Applying SQL for query optimization](#44-data-transformation-applying-sql-for-query-optimization)
- [Quick-review cheat sheet](#quick-review-cheat-sheet)

---

## 4.1 Evaluate query performance

### 4.1 Evaluate query performance: Query Profile and performance tuning

**Core idea:** The Query Profile in Snowsight is a graphical plan of an executed query. It shows each operator, the time spent in each, and statistics such as partitions scanned and bytes spilled. Use it to find the operator causing the slowdown, then fix the cause: the SQL, the table layout, or the warehouse.

**Key facts:**
- Location: Snowsight **Monitoring » Query History** → select a query → **Query Profile** tab.
- Snowsight Query History covers the **last 14 days**. User information is missing for queries older than **7 days**.
- The **Most Expensive Nodes** pane shows the slowest operators. `GET_QUERY_OPERATOR_STATS` returns the same data in SQL.
- Statistics to know:
  - **Pruning:** *Partitions scanned* vs *Partitions total*.
  - **Spilling:** *Bytes spilled to local storage* and *Bytes spilled to remote storage*.
  - **IO:** *Percentage scanned from cache* (warehouse cache hits).
- Common problems the profile reveals, and their fixes:

| Problem | How it shows in the profile | Fix |
|---|---|---|
| **Exploding join** | A Join operator outputs far more rows than it takes in, often with a long run time. Usual causes are a missing join condition (Cartesian product) or one-to-many matches. | Fix or add the join condition. Filter the inputs (WHERE in subqueries) before the join. |
| **UNION without ALL** | A UnionAll operator with an extra Aggregate on top, which removes duplicates. | Use `UNION ALL` if duplicates are impossible or acceptable. |
| **Spilling** (query too big for memory) | Non-zero bytes spilled. Data spills to **local** disk first, then to **remote** storage. Remote spilling is much slower. | Use a larger warehouse (more memory and local disk), or process the data in smaller batches. |
| **Inefficient pruning** | *Partitions scanned* is close to *Partitions total* in a TableScan. | Filter on columns that match how the data is stored (clustering), add a clustering key, or use search optimization. |
| **Queuing** | Time spent queued (`QUEUED_OVERLOAD_TIME`). | More clusters through a multi-cluster warehouse (for concurrency), a larger warehouse, fewer concurrent queries, or moving workloads to separate warehouses. |

**Exam traps:**
- Spilling means *memory* pressure. The fix is a **bigger warehouse (scale up)**, not more clusters.
- Queuing from many concurrent users is fixed by **scaling out** (multi-cluster, Enterprise Edition or higher), not by scaling up.
- "Remote" spilling is worse than "local" spilling.
- Snowflake does **not** prune on predicates that contain a subquery, even when the subquery returns a constant.

**Docs:**
- https://docs.snowflake.com/en/user-guide/ui-snowsight-activity
- https://docs.snowflake.com/en/user-guide/performance-query-exploring
- https://docs.snowflake.com/en/user-guide/tables-clustering-micropartitions

### 4.1 Evaluate query performance: Query Insights

**Core idea:** Query Insights are automatic messages attached to a query. They name a specific performance problem, such as an exploding join, and suggest a fix. They appear in the Query Profile's **Query Insights** pane and in the `SNOWFLAKE.ACCOUNT_USAGE.QUERY_INSIGHTS` view.

**Key facts:**

| Insight type ID | Meaning | Recommended fix |
|---|---|---|
| `QUERY_INSIGHT_EXPLODING_JOIN` / `..._NESTED_EXPLODING_JOIN` | The join produces far more rows than its inputs. | Fix or add join conditions. Add WHERE clauses to subqueries. |
| `QUERY_INSIGHT_JOIN_WITH_NO_JOIN_CONDITION` | Cross join. | Add join conditions. |
| `QUERY_INSIGHT_INEFFICIENT_JOIN_CONDITION` | The join condition is too complex. | Simplify the join condition. |
| `QUERY_INSIGHT_NO_FILTER_ON_TOP_OF_TABLE_SCAN` | Full table scan with no filter. | Add a WHERE clause. |
| `QUERY_INSIGHT_UNSELECTIVE_FILTER` / `..._INAPPLICABLE_FILTER_ON_TABLE_SCAN` | The filter removes few rows, so pruning is poor. | Make the filter more selective. |
| `QUERY_INSIGHT_LIKE_WITH_LEADING_WILDCARD` | `LIKE '%abc'`. | Avoid the leading wildcard, or enable search optimization. |
| `QUERY_INSIGHT_REMOTE_SPILLING` | Data spilled to remote storage. | Use a larger warehouse, or smaller batches. |
| `QUERY_INSIGHT_QUEUED_OVERLOAD` | Queued too long on an overloaded warehouse. | Use a larger warehouse, or reduce concurrent queries on it. |
| `QUERY_INSIGHT_UNNECESSARY_UNION_DISTINCT` | `UNION` where the inputs are disjoint. | Use `UNION ALL`. |
| `QUERY_INSIGHT_INEFFICIENT_AGGREGATE` | DISTINCT or GROUP BY that does not change the result. | Remove it. |
| `QUERY_INSIGHT_FILTER_WITH_CLUSTERING_KEY`, `..._SEARCH_OPTIMIZATION_USED` | Positive insights: the query benefited from the clustering key or search optimization. | None needed. |

- Not produced for: result-reuse (cached) queries, EXPLAIN, hybrid tables, secure objects, Native App queries, multi-step plans, or interactive tables.

**Exam traps:**
- There is no insight literally named "inefficient pruning". The closest are **Filter not selective** and **Filter not applicable**. In the Query Profile you detect it by comparing partitions scanned with partitions total.
- A query served from the result cache gets **no** insights, because it did not execute.

**Docs:**
- https://docs.snowflake.com/en/user-guide/query-insights

### 4.1 Evaluate query performance: ACCOUNT_USAGE QUERY_HISTORY

**Core idea:** `SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY` holds one row per query for the whole account, with timing, spilling, pruning, queuing, and cache statistics. It is the SQL way to find slow or expensive queries at scale.

**Key facts:**
- Retention: **365 days**. Latency: **up to 45 minutes**.
- By comparison, the `INFORMATION_SCHEMA.QUERY_HISTORY` table function covers only the **last 7 days**, but it has no latency.
- Only **ACCOUNTADMIN** can access ACCOUNT_USAGE views by default. Other roles must be granted access.
- Columns to know:
  - `BYTES_SPILLED_TO_LOCAL_STORAGE` and `BYTES_SPILLED_TO_REMOTE_STORAGE`
  - `PARTITIONS_SCANNED` and `PARTITIONS_TOTAL` (pruning)
  - `QUEUED_OVERLOAD_TIME` (warehouse busy) and `QUEUED_PROVISIONING_TIME` (warehouse starting, resuming, or resizing), both in **ms**
  - `PERCENTAGE_SCANNED_FROM_CACHE` (0.0 to 1.0, warehouse cache)
  - `QUERY_TAG` (set by the `QUERY_TAG` session parameter)
  - `QUERY_HASH` and `QUERY_PARAMETERIZED_HASH` (group repeated queries)
  - `CREDITS_USED_CLOUD_SERVICES`
- `WAREHOUSE_LOAD_HISTORY` latency is **up to 3 hours**. A warehouse load value **> 1** means queries were queued.

**Exam traps:**
- Asked for history older than 7 days? Use ACCOUNT_USAGE. Asked for real-time data? Use INFORMATION_SCHEMA or Snowsight.
- `QUEUED_PROVISIONING_TIME` is not the same as `QUEUED_OVERLOAD_TIME`. Only overload means the warehouse is too busy.

**SQL example:**
```sql
SELECT query_id,
       warehouse_name,
       total_elapsed_time,
       bytes_spilled_to_remote_storage,
       partitions_scanned,
       partitions_total,
       queued_overload_time
FROM snowflake.account_usage.query_history
WHERE start_time > DATEADD('day', -7, CURRENT_TIMESTAMP())
ORDER BY total_elapsed_time DESC
LIMIT 20;
```

**Docs:**
- https://docs.snowflake.com/en/sql-reference/account-usage/query_history
- https://docs.snowflake.com/en/user-guide/performance-query-exploring

### 4.1 Evaluate query performance: ACCOUNT_USAGE QUERY_ATTRIBUTION_HISTORY

**Core idea:** `QUERY_ATTRIBUTION_HISTORY` shows how many warehouse **credits each query** used. Use it for chargeback, for finding the most expensive queries, users, or tags, and for costing a stored procedure as a whole.

**Key facts:**
- Retention: **365 days**. Latency: **up to 8 hours**.
- `CREDITS_ATTRIBUTED_COMPUTE`: warehouse credits for the query's execution. It **excludes warehouse idle time**.
- `CREDITS_USED_QUERY_ACCELERATION`: QAS credits (NULL if the query was not accelerated). The full cost of an accelerated query is this value plus `CREDITS_ATTRIBUTED_COMPUTE`.
- `PARENT_QUERY_ID` and `ROOT_QUERY_ID`: sum by `ROOT_QUERY_ID` to get the total cost of a stored procedure.
- Group recurring queries by `QUERY_PARAMETERIZED_HASH`. Columns `QUERY_HASH`, `QUERY_TAG`, `WAREHOUSE_NAME`, and `USER_NAME` are also available.
- Excluded:
  - queries of about **100 ms or less**
  - idle time
  - storage, data transfer, cloud services, and serverless features
  - Adaptive Warehouse jobs (use `QUERY_METERING_HISTORY` for those)
- Roles granted the **USAGE_VIEWER** or **GOVERNANCE_VIEWER** database role can view it.

**Exam traps:**
- Adding up attributed credits will **not** equal the warehouse bill, because idle time is not attributed. Use `WAREHOUSE_METERING_HISTORY` for total warehouse cost.
- QUERY_HISTORY measures time and performance. QUERY_ATTRIBUTION_HISTORY measures credits per query.

**SQL example:**
```sql
SELECT query_parameterized_hash,
       COUNT(*) AS run_count,
       SUM(credits_attributed_compute) AS total_credits
FROM snowflake.account_usage.query_attribution_history
WHERE start_time > DATEADD('day', -30, CURRENT_TIMESTAMP())
GROUP BY query_parameterized_hash
ORDER BY total_credits DESC
LIMIT 10;
```

**Docs:**
- https://docs.snowflake.com/en/sql-reference/account-usage/query_attribution_history

### 4.1 Evaluate query performance: Workload management best practices

**Core idea:** Put **similar** workloads (similar complexity and similar data sets) on the same warehouse, and put different workloads on separate warehouses. This makes sizing predictable, keeps one workload from slowing another, and improves cache reuse.

**Key facts:**
- Snowflake's guidance: "Run relatively similar queries (in complexity and data sets) on the same warehouse." Mixing very different queries makes load analysis and sizing harder.
- Warehouses do not share compute, so one warehouse never affects another's performance. Separate warehouses for ETL/loading, BI, and data science is the standard pattern.
- **Scale up** (resize) fixes complex or large queries and spilling. It is not meant for concurrency. A resize does not affect queries already running; the new resources serve queued and new queries.
- **Scale out** (multi-cluster, **Enterprise+**) fixes concurrency and queuing. Use **Auto-scale** mode unless Maximized mode is specifically required. Keep the minimum cluster count at 1 unless you need high availability.
- Auto-suspend guidance from the warehouse cache docs:
  - tasks: suspend immediately
  - DevOps, DataOps, and data science: about **5 min**
  - BI and SELECT query warehouses: **at least 10 min**, to keep the cache warm
- Each resume is billed a **60-second minimum**, so a very short auto-suspend on a steady workload wastes credits.
- A large account may benefit from a dedicated X-Small warehouse for Snowsight UI tasks.
- To find patterns, group queries with `QUERY_PARAMETERIZED_HASH`, or tag them with `QUERY_TAG`. A cheap query that runs very often can still be the costliest overall.

**Exam traps:**
- "Many users, queries queued" calls for a multi-cluster warehouse, not a bigger warehouse.
- "One huge query is slow or spilling" calls for a bigger warehouse, not more clusters.
- Multi-cluster warehouses need **Enterprise** Edition.

**Docs:**
- https://docs.snowflake.com/en/user-guide/warehouses-considerations
- https://docs.snowflake.com/en/user-guide/performance-query-warehouse-cache
- https://docs.snowflake.com/en/user-guide/intro-key-concepts

---

## 4.2 Optimize query performance

### 4.2 Optimize query performance: Query Acceleration Service (QAS)

**Core idea:** QAS lets a warehouse temporarily borrow extra **serverless** compute to offload parts of large, eligible queries. It helps outlier queries that scan a lot of data, so you don't have to resize the whole warehouse for them.

**Key facts:**
- Edition: **Enterprise or higher**.
- Enable it per warehouse with `ENABLE_QUERY_ACCELERATION = TRUE`. It is **enabled by default** on Gen2 standard warehouses and on multi-cluster warehouses.
- Eligible workloads:
  - large scans with an **aggregation or a selective filter**
  - large scans that insert or copy many rows (**INSERT, COPY**)
  - ad hoc analytics, and workloads with unpredictable data volume
- Common reasons a query is **not** eligible:
  - too few partitions to scan
  - a filter that is not selective enough, or a GROUP BY with too many distinct values
  - nondeterministic functions (`SEQ`, `RANDOM`)
  - a LIMIT clause that blocks acceleration (Snowflake now evaluates these automatically)
- Eligibility depends on the query plan and warehouse size. There is no fixed size cutoff.
- **Scale factor** (`QUERY_ACCELERATION_MAX_SCALE_FACTOR`):
  - It caps the extra compute as a multiple of the warehouse size, for the whole warehouse.
  - **Default 8.** **0 = no upper limit.**
  - Example: a Medium warehouse (4 credits/hr) at scale factor 5 can lease up to 20 extra credits/hr.
- Find candidates:
  - `SYSTEM$ESTIMATE_QUERY_ACCELERATION('<query_id>')`
  - the `ACCOUNT_USAGE.QUERY_ACCELERATION_ELIGIBLE` view
- Billing is serverless compute, per second, separate from warehouse credits. Track it in `QUERY_ACCELERATION_HISTORY`.

**Exam traps:**
- Scale factor 0 means **unlimited**, not disabled. Disable QAS with `ENABLE_QUERY_ACCELERATION = FALSE`.
- QAS helps **large scans with selective filters or aggregations**. It does not help point lookups (that is SOS) or concurrency (that is multi-cluster).

**SQL example:**
```sql
ALTER WAREHOUSE analytics_wh SET
    ENABLE_QUERY_ACCELERATION = TRUE
    QUERY_ACCELERATION_MAX_SCALE_FACTOR = 4;

SELECT PARSE_JSON(SYSTEM$ESTIMATE_QUERY_ACCELERATION('<query_id>'));
```

**Docs:**
- https://docs.snowflake.com/en/user-guide/query-acceleration-service

### 4.2 Optimize query performance: Search Optimization Service (SOS)

**Core idea:** SOS builds a persistent **search access path**, a structure that records which micro-partitions might contain which values. Queries can then skip most partitions for **highly selective lookups** that return few rows. It is like a secondary index, maintained by Snowflake in the background.

**Key facts:**
- Edition: **Enterprise or higher**.
- Supported query types:
  - **Point lookups** with equality or `IN` (and some range queries)
  - **Substring and regex** searches: `LIKE`, `ILIKE`, `RLIKE`
  - **Semi-structured** VARIANT, OBJECT, and ARRAY: equality, `IN`, `ARRAY_CONTAINS`, `ARRAYS_OVERLAP`, substring, and NULL checks
  - **Structured** ARRAY, OBJECT, and MAP columns
  - **Geospatial** functions on `GEOGRAPHY`
  - **Full-text** `SEARCH` and `SEARCH_IP`
- Enable it on the whole table with `ALTER TABLE t ADD SEARCH OPTIMIZATION;`. This enables EQUALITY on all eligible columns **except semi-structured and GEOGRAPHY** columns.
- Enable it per column with `ON EQUALITY(col)`, `SUBSTRING(col)`, `GEO(col)`, or `FULL_TEXT(col)`. A VARIANT path also works, e.g. `EQUALITY(v:user.uuid)`.
- Privileges: **OWNERSHIP** on the table plus **ADD SEARCH OPTIMIZATION** on the schema. Querying needs only SELECT.
- The access path is built in the background, and queries are not accelerated until it finishes. Check progress with `SHOW TABLES` (`search_optimization_progress`) and inspect the configuration with `DESCRIBE SEARCH OPTIMIZATION ON t`.
- Cost:
  - **Storage:** the access path is typically about **1/4 of the table size** (worst case close to 100%).
  - **Compute:** serverless, for the initial build and ongoing maintenance. High churn raises the cost.
  - No warehouse is needed.
- Estimate cost with `SYSTEM$ESTIMATE_SEARCH_OPTIMIZATION_COSTS` (estimates can be off by 50% or more).
- Casting the table column (e.g. `CAST(col AS NUMBER) = 5`) makes the query ineligible. Casting the constant is fine.

**Exam traps:**
- SOS is for **needle-in-a-haystack** queries that return a few rows. Range scans over large ranges suit clustering better.
- SOS has storage **and** compute cost. Clustering has no extra table storage, though it can add Fail-safe storage.
- `ADD SEARCH OPTIMIZATION` with no `ON` clause does **not** cover VARIANT or GEOGRAPHY columns.

**SQL example:**
```sql
ALTER TABLE web_events
    ADD SEARCH OPTIMIZATION ON EQUALITY(user_id), SUBSTRING(url);
```

**Docs:**
- https://docs.snowflake.com/en/user-guide/search-optimization-service
- https://docs.snowflake.com/en/user-guide/search-optimization/enabling
- https://docs.snowflake.com/en/user-guide/search-optimization/cost-estimation

### 4.2 Optimize query performance: Clustering keys and Automatic Clustering

**Core idea:** Snowflake stores data in **micro-partitions** in the order it was loaded. A **clustering key** tells Snowflake to co-locate rows with similar key values, so filters on that key prune more partitions. The **Automatic Clustering** service reclusters the table in the background as data changes.

**Key facts:**
- Micro-partitions:
  - **50–500 MB uncompressed** data each, stored by column.
  - Metadata per partition includes each column's value range (min/max) and number of distinct values.
- Use a clustering key when:
  - the table is **very large (typically multi-TB)**
  - queries are **selective** or sort on the same columns
  - the table is **queried often and changed rarely**
  - queries have slowed down over time, or clustering depth is high
- Choosing columns:
  - **3–4 columns or expressions maximum**
  - prioritise columns used in selective filters (often dates), then join columns
  - order multi-column keys from **lowest to highest cardinality**
  - avoid very low cardinality (e.g. a boolean). For very high cardinality, cluster on an expression such as `TO_DATE(ts)`.
- Syntax:
  - `CREATE TABLE … CLUSTER BY (…)` or `ALTER TABLE … CLUSTER BY (…)`
  - `ALTER TABLE … CLUSTER BY AUTO` (Snowflake chooses the key)
  - `ALTER TABLE … DROP CLUSTERING KEY`
  - suspend or resume with `ALTER TABLE … SUSPEND RECLUSTER` / `RESUME RECLUSTER`
- **One clustering key per table.** VARIANT, OBJECT, ARRAY, and GEOGRAPHY columns can't be used directly, but expressions on VARIANT paths can.
- **Clustering depth:**
  - the average depth of overlapping micro-partitions for the given columns
  - **minimum 1** for a populated table, **0 for an empty table**; **smaller is better**
  - partitions with no overlap are in a "constant state"
  - depth is only an indicator; query performance is the real test
- `SYSTEM$CLUSTERING_INFORMATION('table' [, '(col1, col2)'])` returns JSON with:
  - `cluster_by_keys`, `total_partition_count`, `total_constant_partition_count`
  - `average_overlaps`, `average_depth`, `partition_depth_histogram`, `clustering_errors`
  - It works on **any** columns, even when the table has no clustering key, which helps when choosing one. For tables with more than 2 million partitions it samples a subset.
- `SYSTEM$CLUSTERING_DEPTH` returns the average depth only.
- Cost:
  - Automatic Clustering is **serverless**: no warehouse, and resource monitors can't control it.
  - It adds storage, because replaced partitions are kept for Time Travel and Fail-safe.
  - Estimate with `SYSTEM$ESTIMATE_AUTOMATIC_CLUSTERING_COSTS`. Track with `AUTOMATIC_CLUSTERING_HISTORY`.
- Edition: available in **Standard** Edition, per the docs' storage-optimization comparison.
- New in 2026: **Optima Clustering** applies to tables clustered on or after **1 Sep 2026**. It bills a flat rate per GB of data ingested instead of compute time. Older clustered tables keep the previous behaviour, now called "Clustering Classic".
- `CREATE TABLE … CLONE` copies the key, but Automatic Clustering is suspended on the clone. `CREATE TABLE … AS SELECT` does **not** copy the key.

**Exam traps:**
- Clustering is **not** recommended for small tables or tables with heavy, frequent DML.
- A high-cardinality key (e.g. a raw timestamp or UUID) is expensive. Use an expression to reduce cardinality.
- Clustering helps **range or inequality filters** and broad selective scans. SOS helps point lookups.
- Clustering depth: lower is better, and 1 is the best possible for a populated table.

**SQL example:**
```sql
ALTER TABLE sales CLUSTER BY (TO_DATE(sold_at), region_id);

SELECT SYSTEM$CLUSTERING_INFORMATION('sales', '(TO_DATE(sold_at))');
```

**Docs:**
- https://docs.snowflake.com/en/user-guide/tables-clustering-keys
- https://docs.snowflake.com/en/user-guide/tables-clustering-micropartitions
- https://docs.snowflake.com/en/user-guide/tables-auto-reclustering
- https://docs.snowflake.com/en/sql-reference/functions/system_clustering_information
- https://docs.snowflake.com/en/user-guide/performance-query-storage

### 4.2 Optimize query performance: Materialized views (MVs)

**Core idea:** A materialized view stores a **pre-computed result** of a query on one table, and Snowflake keeps it current in the background. It pays off when an expensive query (aggregation, semi-structured parsing, external tables) runs often against data that changes rarely.

**Key facts:**
- Edition: **Enterprise or higher**.
- Limitations:
  - **one table only**: no joins, including self-joins
  - the source can't be another view or MV, a dynamic table, a hybrid table, or a UDTF
  - **not allowed:** UDFs (including external functions), **window functions**, HAVING, ORDER BY, LIMIT, GROUPING SETS / ROLLUP / CUBE, nested subqueries, MINUS / EXCEPT / INTERSECT
  - only **deterministic** functions; `CURRENT_TIMESTAMP` and `CURRENT_TIME` are not allowed
  - only a fixed set of aggregates (SUM, COUNT, MIN, MAX, AVG, APPROX_COUNT_DISTINCT, the STDDEV and VARIANCE families, and others); no nested aggregates and no DISTINCT combined with aggregates
  - GROUP BY keys must appear in the SELECT list
  - can't be created with Time Travel (AT or BEFORE), and you can't query an MV with AT or BEFORE
- **Always current:** if background maintenance lags, Snowflake reads the not-yet-refreshed base-table partitions, so results are never stale (the query may just be slower).
- **Automatic query rewrite:** the optimizer can redirect a query against the base table to the MV. Users don't have to reference the MV.
- Cost:
  - storage for the stored results
  - **serverless** compute for maintenance, shown under the `MATERIALIZED_VIEW_MAINTENANCE` warehouse and in `MATERIALIZED_VIEW_REFRESH_HISTORY`
  - resource monitors can't control it
  - suspending maintenance mostly defers the cost rather than removing it
- An MV can have its own clustering key, different from the base table's.
- `SHOW MATERIALIZED VIEWS` reports `REFRESHED_ON`, `COMPACTED_ON`, and `BEHIND_BY`.

**MV vs dynamic table:**

| | Materialized view | Dynamic table |
|---|---|---|
| Joins | No (single table) | Yes: joins, aggregations, window functions |
| Freshness | Always current | Within `TARGET_LAG` (minimum **1 minute**; `DOWNSTREAM` option) |
| Refresh compute | Serverless | **Your virtual warehouse** runs each refresh |
| Query rewrite by optimizer | Yes | No |
| Typical use | Speed up repeated queries on one table | Declarative multi-step ELT pipelines |

**Exam traps:**
- "Need joins" or "pipeline": dynamic table, not an MV.
- MVs don't support window functions, HAVING, ORDER BY, or LIMIT.
- MVs are never stale to the querying user. Maintenance lag affects speed, not correctness.
- An MV over a table that changes often can cost more than it saves.

**SQL example:**
```sql
CREATE MATERIALIZED VIEW daily_sales_mv AS
SELECT sale_date,
       store_id,
       SUM(amount) AS total_amount
FROM sales
GROUP BY sale_date, store_id;
```

**Docs:**
- https://docs.snowflake.com/en/user-guide/views-materialized
- https://docs.snowflake.com/en/user-guide/dynamic-tables-comparison
- https://docs.snowflake.com/en/user-guide/dynamic-tables-about

### 4.2 Comparison table: QAS vs SOS vs clustering vs MVs

| | Query Acceleration Service | Search Optimization Service | Clustering (Automatic Clustering) | Materialized views |
|---|---|---|---|---|
| **Best for** | Outlier queries with large scans plus a selective filter or aggregation; large INSERT/COPY | Point lookups returning few rows; LIKE/RLIKE substring; VARIANT fields; geospatial; full-text SEARCH | Range or inequality filters and sorts on the key on multi-TB tables | Expensive, repeated aggregations or semi-structured parsing on one table; external tables |
| **Scope** | Per **warehouse** | Per **table or column** | Per **table** (1 key) | Per **view** (1 base table) |
| **Edition** | Enterprise+ | Enterprise+ | Standard | Enterprise+ |
| **Compute** | Serverless, per second, capped by scale factor (default 8) | Serverless build and maintenance | Serverless reclustering | Serverless maintenance |
| **Extra storage** | None | Yes (~1/4 of table, typical) | None for the table (but more Time Travel and Fail-safe) | Yes (stored results) |
| **Enable** | `ALTER WAREHOUSE … SET ENABLE_QUERY_ACCELERATION = TRUE` | `ALTER TABLE … ADD SEARCH OPTIMIZATION [ON …]` | `ALTER TABLE … CLUSTER BY (…)` | `CREATE MATERIALIZED VIEW … AS SELECT …` |
| **Estimate cost** | `SYSTEM$ESTIMATE_QUERY_ACCELERATION` | `SYSTEM$ESTIMATE_SEARCH_OPTIMIZATION_COSTS` | `SYSTEM$ESTIMATE_AUTOMATIC_CLUSTERING_COSTS` | No estimator |

All of the table-level features can be combined, but their costs add up. Reclustering a base table also increases SOS and MV maintenance.

**Docs:**
- https://docs.snowflake.com/en/user-guide/performance-query-storage
- plus the pages above

---

## 4.3 Snowflake caching

### Where each cache lives

| Cache | Layer | Needs a running warehouse? | Lifetime |
|---|---|---|---|
| Query result cache | Cloud services layer (results persisted by Snowflake) | No | 24 h, reset on each reuse, max 31 days |
| Metadata (micro-partition stats) | Cloud services layer (metadata management) | No, for metadata-only answers **(unverified for specific queries)** | Always maintained |
| Warehouse (local disk) cache | Compute layer (the virtual warehouse) | Yes | Dropped when the warehouse suspends |

### 4.3 Snowflake caching: Query result cache

**Core idea:** Snowflake keeps the result of every query. If the same query runs again and nothing relevant has changed, Snowflake returns the stored result without executing the query.

**Key facts:**
- Results persist for **24 hours**. Each reuse resets the 24-hour clock, up to a maximum of **31 days** from the first execution. After that the result is purged.
- Results larger than **100 KB** use a security token that expires after **6 hours**. A new token can be fetched while the result is still cached.
- All of these conditions must hold for reuse:
  - the new query **exactly matches** the earlier one (differences in case or table aliases prevent reuse)
  - no non-reusable functions such as `UUID_STRING`, `RANDOM`, or `RANDSTR`
  - no external functions, and no hybrid tables
  - the underlying table data has not changed, and its micro-partitions have not changed (e.g. through reclustering)
  - the persisted result is still available
  - the role has the required privileges on all tables (for SHOW queries, the role must be the same)
  - configuration options that affect the result have not changed
- Even when every condition holds, reuse is not guaranteed.
- Controlled by the **`USE_CACHED_RESULT`** parameter (default TRUE), which can be set at the account, user, or session level.
- `RESULT_SCAN(LAST_QUERY_ID())` lets you query a previous result as a table.
- Reuse skips execution, so no warehouse is needed. **(Unverified: the docs don't explicitly say "no warehouse credits", but this is the standard exam answer.)**

**Exam traps:**
- The cache is not per user. Any role with privileges on the underlying tables can reuse the result, but the SQL text must match exactly.
- `SELECT ... CURRENT_TIMESTAMP()`-style or `RANDOM()` queries won't reuse.
- Turn the cache off with `ALTER SESSION SET USE_CACHED_RESULT = FALSE` when benchmarking.
- 24 hours is the base lifetime. 31 days is the maximum with repeated reuse.

**SQL example:**
```sql
ALTER SESSION SET USE_CACHED_RESULT = FALSE;

SELECT *
FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
LIMIT 10;
```

**Docs:**
- https://docs.snowflake.com/en/user-guide/querying-persisted-results

### 4.3 Snowflake caching: Metadata cache

**Core idea:** Snowflake's cloud services layer stores statistics for every micro-partition, such as row counts and per-column min/max and distinct counts. Some queries can be answered from this metadata alone, with no data scan.

**Key facts:**
- Docs confirmed:
  - Per-partition metadata includes **value ranges for each column**, **number of distinct values**, and other properties used for optimization.
  - Metadata management is a function of the **cloud services layer**.
  - Some DML is metadata-only. For example, deleting all rows needs no data rewrite.
  - Metadata drives **pruning**.
- **(Unverified, standard exam answer):**
  - `SELECT COUNT(*) FROM t`, plus `MIN()` and `MAX()` on many column types, can be answered from metadata **without a running warehouse**. The Query Profile then shows a "METADATA-BASED RESULT".
  - `SHOW` and `DESCRIBE` commands also need no warehouse.
  - These consume only cloud services credits, which are billed only above **10% of daily warehouse usage**. The 10% rule itself is verified in the cost docs.

**Exam traps:**
- `COUNT(*)` with a `WHERE` or `GROUP BY` usually needs a warehouse.
- Querying `INFORMATION_SCHEMA` views needs a warehouse. `SHOW` commands don't.

**Docs:**
- https://docs.snowflake.com/en/user-guide/tables-clustering-micropartitions
- https://docs.snowflake.com/en/user-guide/intro-key-concepts
- https://docs.snowflake.com/en/user-guide/cost-understanding-compute

### 4.3 Snowflake caching: Warehouse (local disk) cache

**Core idea:** A running warehouse caches table data it has read from remote storage on its local storage. Later queries on the **same warehouse** that need the same data read it from the cache instead of remote storage. The cache disappears when the warehouse suspends.

**Key facts:**
- The cache lives in the **compute layer**, per warehouse. It is not shared between warehouses.
- **Dropped when the warehouse is suspended.** The first queries after a resume are slower while the cache rebuilds.
- Larger warehouses have larger caches.
- Measure it with `PERCENTAGE_SCANNED_FROM_CACHE` in QUERY_HISTORY, or *Percentage scanned from cache* in the Query Profile.
- Trade-off: a short auto-suspend saves credits but loses the cache.
  - BI and query warehouses: **≥ 10 min**
  - ad hoc, DevOps, and data science: **~5 min**
  - tasks: suspend immediately
- `AUTO_SUSPEND` is set in **seconds** (e.g. `600` = 10 minutes).
- **(Unverified, not stated on the cache page):** the cache is held on the warehouse nodes' SSD or local disk.

**Exam traps:**
- The result cache survives a warehouse suspend because it is in cloud services. The warehouse cache does not.
- The warehouse cache helps queries that touch **the same data**, even if the SQL text differs. The result cache needs **identical SQL**.

**Docs:**
- https://docs.snowflake.com/en/user-guide/performance-query-warehouse-cache
- https://docs.snowflake.com/en/user-guide/warehouses-considerations

---

## 4.4 Data transformation

### 4.4 Data transformation: Structured data and aggregate functions

**Core idea:** Aggregate functions collapse many rows into one value per group, using GROUP BY. Beyond the standard SUM, COUNT, AVG, MIN, and MAX, Snowflake has approximate functions that are much faster on very large data, and functions that build semi-structured values.

**Key facts:**
- Categories:
  - **General:** `AVG`, `COUNT`, `SUM`, `MIN`, `MAX`, `MEDIAN`, `MODE`, `ANY_VALUE`
  - **Semi-structured:** `ARRAY_AGG`, `OBJECT_AGG`
  - **Cardinality estimation (HyperLogLog):** `APPROX_COUNT_DISTINCT`, `HLL`
  - **Frequency estimation:** `APPROX_TOP_K`
  - **Percentile estimation (t-Digest):** `APPROX_PERCENTILE`
  - **Similarity (MinHash):** `MINHASH`, `APPROXIMATE_SIMILARITY`
  - **Boolean and bitwise:** `BOOLAND_AGG`, `BITAND_AGG`, and others
  - **Hash:** `HASH_AGG`
  - **Utilities:** `GROUPING`, `GROUPING_ID`
  - **Ordered-set syntax:** `LISTAGG`, `PERCENTILE_CONT`, and `PERCENTILE_DISC` use `WITHIN GROUP (ORDER BY …)`
- NULLs:
  - Most aggregates **ignore NULLs**, so `AVG(1, 5, NULL) = 3`. If every input is NULL, the result is NULL.
  - `COUNT(x, y)` skips a row if **any** listed column is NULL.
  - An aggregate always returns **exactly one row**, even for zero input rows (typically NULL).
  - GROUP BY keeps NULL as its own group.

**Exam traps:**
- `COUNT(*)` counts all rows. `COUNT(col)` skips NULLs.
- Approximate functions (HLL-based) trade a small error for speed and memory. Exam questions often call this "estimate distinct count on billions of rows".
- **Data type synonyms:** Snowflake stores and displays the base type, whatever name you wrote in DDL. Snowsight, `DESC TABLE` and `SHOW COLUMNS` show the base type.

  | You write | Stored / shown as |
  |---|---|
  | CHAR, CHARACTER, NCHAR, STRING, TEXT, NVARCHAR, VARCHAR2 | **VARCHAR** (e.g., `CHARACTER(25)` → `VARCHAR(25)`) |
  | DECIMAL, NUMERIC | NUMBER |
  | INT, INTEGER, BIGINT, SMALLINT, TINYINT, BYTEINT | NUMBER(38,0) (precision can't be set) |
  | DOUBLE, DOUBLE PRECISION, REAL, FLOAT4, FLOAT8 | FLOAT (all 64-bit) |
  | DATETIME | TIMESTAMP_NTZ |
  | TIMESTAMP | Set by `TIMESTAMP_TYPE_MAPPING`; default **TIMESTAMP_NTZ** |

  - `CHAR` with no length = `VARCHAR(1)`. `VARCHAR` with no length = 16,777,216 characters (max 128 MB).
  - CHAR values are **not** space-padded.
  - Declared VARCHAR length has no effect on storage or performance.

**Docs:**
- https://docs.snowflake.com/en/sql-reference/functions-aggregation
- https://docs.snowflake.com/en/sql-reference/data-types-text
- https://docs.snowflake.com/en/sql-reference/data-types-numeric

### 4.4 Data transformation: Semi-structured data (VARIANT, OBJECT, ARRAY)

**Core idea:** Snowflake loads JSON, Avro, Parquet, ORC, and XML into a **VARIANT** column and lets you query nested fields directly with path notation. `FLATTEN` turns nested arrays or objects into rows, so they can be joined and aggregated like normal tables.

**Key facts:**
- Types:
  - **VARIANT** holds any value, including OBJECT and ARRAY.
  - **OBJECT** holds key-value pairs. Keys are VARCHAR and values are VARIANT.
  - **ARRAY** holds a list of VARIANT elements with a **0-based** index. An out-of-range index returns NULL.
- Maximum size: **128 MB uncompressed** per VARIANT, OBJECT, or ARRAY value. The practical limit is usually smaller because of internal overhead.
- Structured types such as `ARRAY(INTEGER)`, `OBJECT(city VARCHAR)`, and `MAP` fix the element types. They are documented separately.
- Path notation:
  - **Dot:** `src:salesperson.name`
  - **Bracket:** `src['salesperson']['name']` (single quotes)
  - **Array element:** `src:vehicle[0].price`
  - Keys with spaces or special characters need double quotes: `src:"company name"`.
- **Case:** column names are case-**insensitive**, but JSON key names are case-**sensitive**.
- **Casting:** extracted values are VARIANT, so strings display **in double quotes** (`"Tindel Toyota"`). Cast with `::` to fix this: `src:dealer::VARCHAR`, `src:price::NUMBER`.
- `GET(v, 'key')` and `GET_PATH(v, 'a.b')` are function equivalents of the path notation.
- **PARSE_JSON('…')** converts a JSON string into a VARIANT.
  - SQL NULL input returns SQL NULL.
  - The string `'null'` returns a **VARIANT (JSON) null**, which is a real value and not SQL NULL.
- Constructors and inspection: `OBJECT_CONSTRUCT`, `ARRAY_CONSTRUCT`, `TO_VARIANT`, and `TYPEOF` (returns the type stored in a VARIANT).
- **FLATTEN**:
  - Signature: `FLATTEN(INPUT => …, PATH => …, OUTER => FALSE, RECURSIVE => FALSE, MODE => 'BOTH')`
  - Output columns: **SEQ, KEY, PATH, INDEX, VALUE, THIS**. `INDEX` is NULL for objects. `KEY` is set for objects.
  - `OUTER => TRUE` keeps rows that expand to zero rows (empty or missing input), with NULLs, like a left join.
  - `RECURSIVE => TRUE` expands all nested levels.
  - Used with **LATERAL** so that FLATTEN can reference columns from the table before it in the FROM clause.

**Exam traps:**
- `src:Name` and `src:name` are different JSON keys. `SRC:name` and `src:name` are the same column.
- If no cast is applied, string comparisons and output show quotes. Always cast.
- Without `OUTER => TRUE`, rows with empty arrays disappear.
- VARIANT null is not SQL NULL. `IS NULL` is false for a JSON null.
- **When to flatten into relational columns** (better pruning, less storage): Snowflake recommends it when the semi-structured data contains
  - **dates and timestamps stored as strings** (especially non-ISO 8601),
  - **numbers stored as strings**, or
  - **arrays**.
  - Why: JSON has no native date type, so these are stored as strings in a VARIANT, which is slower to query and larger than a typed column.
- Snowflake extracts up to **200 elements per partition** of a VARIANT into hidden columns. Elements that contain a **JSON null** or **mixed data types** aren't extracted, so queries scan the whole JSON. Use `STRIP_NULL_VALUES = TRUE` at load if nulls just mean "missing".

**SQL example:**
```sql
SELECT o.order_id,
       item.value:sku::VARCHAR AS sku,
       item.value:qty::NUMBER AS qty
FROM orders AS o,
     LATERAL FLATTEN(INPUT => o.payload:items) AS item;
```

**Docs:**
- https://docs.snowflake.com/en/user-guide/querying-semistructured
- https://docs.snowflake.com/en/sql-reference/data-types-semistructured
- https://docs.snowflake.com/en/user-guide/semistructured-considerations
- https://docs.snowflake.com/en/sql-reference/functions/flatten

### 4.4 Data transformation: Unstructured data (directory tables and file URLs)

**Core idea:** Unstructured files such as PDFs and images stay in a stage. A **directory table** catalogs the files in the stage, and Snowflake can generate URLs that give controlled access to each file. You process the files with UDFs or stored procedures (Java or Python), external functions, or the `FILE` data type.

**Key facts:**
- **Directory table:**
  - an implicit object layered on a stage; **not a separate database object** and no grantable privileges of its own
  - works on both internal and external stages
  - enable with `DIRECTORY = (ENABLE = TRUE)` on `CREATE STAGE` or `ALTER STAGE`
  - query with `SELECT … FROM DIRECTORY(@stage)`; the output includes each file's path, size, last-modified time, and file URL
  - refresh manually with `ALTER STAGE … REFRESH`, or automatically through cloud event notifications (billed as Snowpipe charges)
- The three URL types:

| URL type | Function | Expiry | Who can use it |
|---|---|---|---|
| **Scoped URL** | `BUILD_SCOPED_FILE_URL(@stage, 'path')` | When the **result cache period** expires (currently **24 h**) | Only the user who generated it. Good for giving access through a view, UDF, or procedure without granting stage privileges. |
| **File URL** | `BUILD_STAGE_FILE_URL(@stage, 'path')` | **Never** (permanent) | A role with **USAGE** (external stage) or **READ** (internal stage). Snowflake authenticates the caller. |
| **Pre-signed URL** | `GET_PRESIGNED_URL(@stage, 'path', [expiration_sec])` | Default **3600 s** (1 h). Maximum 604800 s (7 days), but 3600 s for stages using an AWS IAM role. | **Anyone** with the link. No Snowflake authentication. |

- Internal stages must use **`ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')`** (server-side) for the URLs to work. The default client-side encryption blocks URL access, and the encryption type can't be changed after the stage is created.
- Privileges:
  - `SELECT FROM DIRECTORY`: READ (internal stage), or READ or USAGE (external stage)
  - `ALTER STAGE … REFRESH`: WRITE (internal stage), or WRITE or USAGE (external stage)
- `TO_FILE` and `TRY_TO_FILE` create a `FILE` value from a stage path.

**Exam traps:**
- Use a pre-signed URL to share with **non-Snowflake users or tools**.
- A permanent link uses a file URL. A temporary link for the current user uses a scoped URL.
- A scoped URL's lifetime is tied to the **result cache (24 h)**.

**SQL example:**
```sql
CREATE STAGE docs_stage
    DIRECTORY = (ENABLE = TRUE)
    ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE');

SELECT relative_path,
       BUILD_SCOPED_FILE_URL(@docs_stage, relative_path) AS scoped_url
FROM DIRECTORY(@docs_stage)
LIMIT 10;
```

**Docs:**
- https://docs.snowflake.com/en/user-guide/unstructured-intro
- https://docs.snowflake.com/en/user-guide/data-load-dirtables
- https://docs.snowflake.com/en/sql-reference/functions/build_scoped_file_url
- https://docs.snowflake.com/en/sql-reference/functions/build_stage_file_url
- https://docs.snowflake.com/en/sql-reference/functions/get_presigned_url

### 4.4 Data transformation: Window functions and QUALIFY

**Core idea:** A window function computes a value for each row from a set of related rows (the window) **without collapsing rows**, unlike GROUP BY. Typical uses are ranking, running totals, and comparing with the previous or next row. `QUALIFY` filters on a window function's result, in the same way that HAVING filters on aggregates.

**Key facts:**
- Syntax: `fn(args) OVER ([PARTITION BY …] [ORDER BY …] [frame])`. `OVER ()` with nothing inside treats all rows as one window.
- Ranking and related functions:
  - `ROW_NUMBER`, `RANK`, `DENSE_RANK`, `NTILE`, `PERCENT_RANK`, `CUME_DIST`
  - `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE`
- Ranking functions **require ORDER BY** inside OVER.
- How the three main ranking functions differ on ties (standard SQL behaviour; the Snowflake syntax page doesn't spell it out):
  - `ROW_NUMBER` gives unique numbers 1, 2, 3, 4.
  - `RANK` gives ties the same rank and then leaves gaps: 1, 1, 3.
  - `DENSE_RANK` gives ties the same rank with no gaps: 1, 1, 2.
- Window frames:
  - **ROWS** counts physical rows. **RANGE** is logical, based on values.
  - Boundaries: `UNBOUNDED PRECEDING`, `n PRECEDING`, `CURRENT ROW`, `n FOLLOWING`, `UNBOUNDED FOLLOWING`.
  - A frame needs ORDER BY.
  - Default frame with ORDER BY for SUM, COUNT, MIN, and MAX: `RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`, which gives a running total. Snowflake recommends stating the frame explicitly.
- **QUALIFY:**
  - evaluated **after** window functions, which come after HAVING, and before DISTINCT, ORDER BY, and LIMIT
  - the query must contain at least one window function, in the SELECT list or in the QUALIFY clause
  - QUALIFY is a Snowflake extension to SQL. It replaces a subquery that wraps the window function.
- Window functions cannot be used in WHERE, because WHERE runs before window functions are computed. That is why QUALIFY exists.

**Exam traps:**
- Deduplicate (keep the latest row per key) with `QUALIFY ROW_NUMBER() OVER (PARTITION BY key ORDER BY ts DESC) = 1`.
- RANK and DENSE_RANK differ only in the gaps after a tie.
- Window functions are **not allowed in materialized views**.

**SQL example:**
```sql
SELECT customer_id,
       order_id,
       order_ts,
       SUM(amount) OVER (
           PARTITION BY customer_id
           ORDER BY order_ts
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS running_total
FROM orders
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY customer_id ORDER BY order_ts DESC
) <= 3;
```

**Docs:**
- https://docs.snowflake.com/en/sql-reference/functions-window-syntax
- https://docs.snowflake.com/en/sql-reference/functions-analytic
- https://docs.snowflake.com/en/sql-reference/constructs/qualify

### 4.4 Data transformation: Applying SQL for query optimization

**Core idea:** Most performance wins come from reading less data and producing fewer intermediate rows. Filter early on columns that allow pruning, select only the columns you need, avoid exploding joins, and let the caches work.

**Key facts:**
- **Select only the needed columns.** Storage is columnar, so queries scan only the columns they reference.
- **Filter on pruning-friendly columns** (clustering or date columns). Snowflake doesn't prune on predicates that contain a subquery.
- **Don't wrap filtered columns in functions or casts** where avoidable. For example, a cast on the column makes the query ineligible for search optimization.
- **Avoid a leading `%` in LIKE**, or enable SOS `SUBSTRING`.
- **`UNION ALL` over `UNION`** when duplicates are impossible or acceptable.
- **Correct join conditions** prevent exploding joins. Filter before you join.
- **Remove DISTINCT or GROUP BY** when it doesn't change the result.
- **Use `QUALIFY`** instead of nested subqueries for top-N per group.
- **Use `APPROX_COUNT_DISTINCT` and the other approximate functions** on huge data when an estimate is enough.
- **Batch DML.** Large, infrequent batches reduce clustering, SOS, and MV maintenance costs.
- **Process in smaller batches or use a larger warehouse** to avoid remote spilling.

**Exam traps:**
- `SELECT *` on a wide table reads every column's data, which costs more IO than you need.
- The result cache needs identical SQL text, so formatting differences can defeat it. **(The docs list case differences and aliases as blockers.)**

**Docs:**
- https://docs.snowflake.com/en/user-guide/query-insights
- https://docs.snowflake.com/en/user-guide/ui-snowsight-activity
- https://docs.snowflake.com/en/user-guide/tables-clustering-micropartitions

---

## Quick-review cheat sheet

1. **Result cache:** lasts 24 h, and each reuse resets the clock, up to **31 days** maximum. It requires identical SQL, unchanged data, the needed privileges, and no RANDOM or UUID functions. Turn it off with `USE_CACHED_RESULT = FALSE`. It lives in the cloud services layer.
2. **Warehouse cache:** local to each warehouse and **lost on suspend**. Use auto-suspend **≥ 10 min** for BI and **~5 min** for ad hoc work. `AUTO_SUSPEND` is set in seconds.
3. **Metadata:** cloud services stores per-partition min/max and distinct counts. Simple `COUNT(*)`, `MIN`, and `MAX` can return without a warehouse (standard exam answer).
4. **Spilling:** local first, then remote, which is worse. Fix with a **bigger warehouse** or smaller batches.
5. **Queuing:** caused by concurrency. Fix with a **multi-cluster warehouse** (Enterprise+, Auto-scale mode) or separate warehouses.
6. **Inefficient pruning:** partitions scanned ≈ partitions total. Fix with a better filter, a clustering key, or SOS.
7. **Exploding join:** join output is much larger than its input. Fix or add join conditions.
8. **ACCOUNT_USAGE.QUERY_HISTORY:** 365 days of history, **≤ 45 min** latency. `INFORMATION_SCHEMA.QUERY_HISTORY` covers only 7 days.
9. **QUERY_ATTRIBUTION_HISTORY:** credits per query, 365 days, **≤ 8 h** latency. It excludes idle time and queries of about 100 ms or less. Sum by `ROOT_QUERY_ID` to cost a stored procedure.
10. **QAS:** Enterprise+, serverless. It helps large scans with a selective filter or aggregation, and INSERT/COPY. **Scale factor default 8; 0 = unlimited.**
11. **SOS:** Enterprise+. For point lookups, substring/regex, VARIANT, geo, and full-text search. Storage is ~1/4 of the table, plus serverless compute. Needs OWNERSHIP on the table plus ADD SEARCH OPTIMIZATION on the schema.
12. **Clustering:** for multi-TB tables only, with **3–4 columns maximum**, ordered from low to high cardinality. Lower depth is better: **1** is best and an empty table is **0**. Inspect with `SYSTEM$CLUSTERING_INFORMATION`. Automatic Clustering is serverless and available in Standard Edition.
13. **Materialized views:** Enterprise+, **single table**, no joins, window functions, HAVING, ORDER BY, LIMIT, or UDFs. Always current, with automatic query rewrite and serverless maintenance.
14. **Dynamic tables:** support joins, `TARGET_LAG` minimum **1 min**, refreshed by **your warehouse**, no query rewrite.
15. **Semi-structured:** VARIANT max **128 MB**. JSON keys are case-sensitive. Cast with `::` to remove quotes. Use `LATERAL FLATTEN` (columns SEQ, KEY, PATH, INDEX, VALUE, THIS), and `OUTER => TRUE` keeps empty rows.
16. **File URLs:**
    - Scoped: 24 h, only the user who generated it.
    - File URL: permanent, needs privileges on the stage.
    - Pre-signed: anyone with the link, default **3600 s**, maximum 7 days.
    - Internal stages need `SNOWFLAKE_SSE` encryption for any of these to work.
17. **QUALIFY:** filters on window functions, the way HAVING does for aggregates. Use `ROW_NUMBER() … = 1` to deduplicate. RANK leaves gaps after ties and DENSE_RANK does not.
