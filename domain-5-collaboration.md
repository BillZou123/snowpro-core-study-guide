# SnowPro Core (COF-C03) — Domain 5.0: Data Collaboration

**Exam weighting:** 10%
**Sources:** Facts checked against docs.snowflake.com in December 2026. Snowflake changes features often, so re-check anything marked *(verify)*.

## Table of contents

- [5.1 Data collaboration and protection](#51-data-collaboration-and-protection)
  - [Replication and failover](#51-data-collaboration-and-protection--replication-and-failover)
  - [Client Redirect](#51-data-collaboration-and-protection--client-redirect)
  - [Secure Data Sharing features](#51-data-collaboration-and-protection--secure-data-sharing-features)
  - [Cloning (zero-copy)](#51-data-collaboration-and-protection--cloning-zero-copy)
  - [Time Travel](#51-data-collaboration-and-protection--time-travel)
  - [Fail-safe](#51-data-collaboration-and-protection--fail-safe)
- [5.2 Data sharing capabilities](#52-data-sharing-capabilities)
  - [Provider, consumer, and reader accounts](#52-data-sharing-capabilities--provider-consumer-and-reader-accounts)
  - [Secure Data Sharing and direct shares](#52-data-sharing-capabilities--secure-data-sharing-and-direct-shares)
  - [Sharing and resharing](#52-data-sharing-capabilities--sharing-and-resharing)
  - [Data clean rooms](#52-data-sharing-capabilities--data-clean-rooms)
- [5.3 Marketplace and listings](#53-marketplace-and-listings)
  - [Snowflake Marketplace](#53-marketplace-and-listings--snowflake-marketplace)
  - [Listings (private vs public; free, limited trial, paid)](#53-marketplace-and-listings--listings)
  - [Native Apps](#53-marketplace-and-listings--native-apps)
- [Quick-review cheat sheet](#quick-review-cheat-sheet)

---

## 5.1 Data collaboration and protection

### 5.1 Data collaboration and protection — Replication and failover

**Core idea**: Replication copies objects from a source account (the **primary**) to target accounts (the **secondary**) in other regions or clouds. A **replication group** gives targets a read-only copy. A **failover group** is a replication group whose secondary can be **promoted** to primary (read-write) during an outage.

**Key facts**
- Database and share replication are available on **all editions**.
- Replicating **account objects** (users, roles, warehouses, network policies, parameters, and so on) and **failover/failback** require **Business Critical Edition or higher**. Failover groups can only be created in Business Critical+ accounts.
- Secondary objects are **read-only**. Users and roles must be created in the source account.
- Replication works across regions and across clouds (AWS, Azure, GCP).
- Replication is **point-in-time consistent** for all objects in a group.
- `REPLICATION_SCHEDULE` sets automatic refreshes (recommended). Creating a secondary triggers an initial refresh, and only one refresh runs at a time.
- Stages and pipes replicate only through replication/failover groups, **not** plain database replication.
- **Not replicated:** temporary tables, external tables, hybrid tables, event tables, temporary stages, **inbound shares**, and **databases created from shares** (imported databases).
- Shares (outbound share objects and their grants) **are** replicated. Dynamic tables, streams, and tasks are also replicated.
- ⚠️ **By default, Snowflake blocks replication from Business Critical to a lower edition.** `IGNORE EDITION CHECK` overrides this.

| | Replication group | Failover group |
|---|---|---|
| Target access | Read-only | Read-only until promoted, then read-write |
| Can fail over? | No | Yes |
| Edition | All (databases and shares); Business Critical+ for account objects | Business Critical+ |

**Exam traps**
- "Replication requires Business Critical" is **wrong** for databases and shares. Only failover and account-object replication need Business Critical.
- ⚠️ **A database created from a share (an imported database) cannot be replicated. To share across regions, the provider replicates its own database.**
- You can't promote a secondary failover group while a refresh is running.

**SQL example**
```sql
-- Source account
CREATE FAILOVER GROUP my_fg
  OBJECT_TYPES = DATABASES, SHARES, USERS, ROLES
  ALLOWED_DATABASES = sales_db
  ALLOWED_ACCOUNTS = myorg.dr_account
  REPLICATION_SCHEDULE = '10 MINUTE';

-- Target account
CREATE FAILOVER GROUP my_fg AS REPLICA OF myorg.prod_account.my_fg;
ALTER FAILOVER GROUP my_fg REFRESH;
ALTER FAILOVER GROUP my_fg PRIMARY;   -- fail over
```

**Docs**: https://docs.snowflake.com/en/user-guide/account-replication-intro

### 5.1 Data collaboration and protection — Client Redirect

**Core idea**: Client Redirect gives applications one connection URL that stays the same during a failover. An administrator moves the URL to point at another account, so apps reconnect there without changing their configuration.

**Key facts**
- Requires **Business Critical Edition or higher**.
- Built on a **connection** object. The URL format is `<organization_name>-<connection_name>.snowflakecomputing.com`, so it doesn't name a specific account.
- There is one **primary** connection. **Secondary** connections in other regions or clouds must have the same name.
- Fail over with `ALTER CONNECTION <name> PRIMARY;` run in the account you want to promote. Run the same command in the original account to fail back.
- Supported clients include Snowsight, SnowSQL, JDBC, ODBC, the Python connector, Snowpark, and the Spark connector (each at a minimum version).

**Exam traps**
- Failover groups handle the **data**, and Client Redirect handles the **connections**. A full business-continuity setup uses both.
- Promoting a failover group doesn't redirect clients. You need `ALTER CONNECTION ... PRIMARY` too.

**SQL example**
```sql
CREATE CONNECTION my_conn;
ALTER CONNECTION my_conn ENABLE FAILOVER TO ACCOUNTS myorg.dr_account;
-- In dr_account during an outage:
ALTER CONNECTION my_conn PRIMARY;
```

**Docs**: https://docs.snowflake.com/en/user-guide/client-redirect

### 5.1 Data collaboration and protection — Secure Data Sharing features

**Core idea**: Snowflake shares data by giving another account **live, read-only access** to your objects through the services layer and metadata store. **No data is copied**, so consumers see changes right away.

**Key facts**
- "No actual data is copied or transferred between accounts."
- Shared objects are **read-only** for consumers.
- The **provider pays for storage**. The **consumer pays only for compute** (their own warehouse). Reader accounts are the exception: there the provider pays for compute too.
- Ways to share: **direct share**, **listing** (private or Marketplace), **data exchange**, and **data clean room**.
- Revoking access takes effect immediately.

**Exam traps**
- Consumers don't pay storage for shared data.
- "Data sharing copies data to the consumer" is false. Only *replication* (for cross-region sharing) creates copies.

**Docs**: https://docs.snowflake.com/en/user-guide/data-sharing-intro

### 5.1 Data collaboration and protection — Cloning (zero-copy)

**Core idea**: `CREATE ... CLONE` creates a copy of a database, schema, or table that **shares the source's micro-partitions**. A clone uses no extra storage until either side changes data. After that, each object stores only its own changed micro-partitions.

**Key facts**
- Cloneable objects include databases, schemas, tables (permanent, transient, temporary, dynamic, event), streams, tasks, pipes, sequences, file formats, external stages, and database roles.
- **Stages:**
  - **External named stages** can be cloned individually. This doesn't affect the referenced cloud storage.
  - **Internal named stages** are **not** cloned with a database or schema **unless** you add `INCLUDE INTERNAL STAGES`.
  - **Table stages** in a clone are **empty**, because files aren't copied.
- **Pipes:**
  - Pipes that reference an **internal** stage are **not cloned**.
  - Pipes that reference an **external** stage are cloned.
  - A cloned pipe with `AUTO_INGEST = FALSE` is paused. With `AUTO_INGEST = TRUE`, it's set to `STOPPED_CLONED`.
- **Tasks** and **alerts** in a cloned database or schema are **suspended** by default.
- **Streams:** unconsumed records in a cloned stream are **inaccessible**.
- **Privileges:**
  - When you clone a database or schema, its **child objects keep their grants**. The **cloned container itself doesn't** inherit grants.
  - When you clone a single table, grants aren't copied unless you add `COPY GRANTS`, which copies all grants except OWNERSHIP.
- **Automatic Clustering** is **suspended** on a cloned table.
- **Sequences and foreign keys:** a cloned table references the cloned sequence or parent table only if both are inside the cloned container. Otherwise it references the source.
- **Not cloneable:**
  - External tables and internal named stages, unless you use `INCLUDE INTERNAL STAGES`.
  - Individual masking or row access policies (they are cloned only as part of a schema).
  - Hybrid tables at schema level (they can be cloned at database level).
- **Table types:**
  - Permanent can be cloned to permanent, transient, or temporary.
  - Transient and temporary can be cloned only to transient or temporary.
- **Cloning with Time Travel:** `AT | BEFORE` is supported for databases, schemas, and tables. The command fails if the point is outside a child's retention period, unless you add `IGNORE TABLES WITH INSUFFICIENT DATA RETENTION`. It also fails if the source didn't exist at that point.

**Exam traps**
- A clone is independent. Later changes to the source don't appear in the clone.
- Grants on the cloned database or schema itself are **not** copied, but grants on objects inside it are.
- Data files in internal stages and table stages don't come with the clone.
- A **consumer** can't clone a shared (imported) database.

**SQL example**
```sql
CREATE DATABASE dev_db CLONE prod_db;
CREATE TABLE orders_bkp CLONE orders
  AT (TIMESTAMP => '2026-12-01 08:00:00'::TIMESTAMP_LTZ);
CREATE SCHEMA s2 CLONE s1 INCLUDE INTERNAL STAGES;
```

**Docs**: https://docs.snowflake.com/en/user-guide/object-clone · https://docs.snowflake.com/en/user-guide/tables-temp-transient

### 5.1 Data collaboration and protection — Time Travel

**Core idea**: Time Travel lets **you** query, clone, or restore data as it was at an earlier point, within a retention period. You use `AT`/`BEFORE` to query or clone the past and `UNDROP` to bring back dropped objects.

**Key facts**

| Edition | Permanent tables | Transient tables | Temporary tables |
|---|---|---|---|
| Standard | 0 or 1 day (default 1) | 0 or 1 day (default 1) | 0 or 1 day (default 1) |
| Enterprise+ | **0 to 90 days** (default 1) | 0 or 1 day | 0 or 1 day |

- Time Travel is on automatically with **1-day** retention and can't be turned off at the account level. Setting retention to **0** disables it for that object.
- A temporary table's effective retention is **24 hours or the rest of the session, whichever is shorter**.
- **`DATA_RETENTION_TIME_IN_DAYS`** can be set on the account (by ACCOUNTADMIN), database, schema, or table. Databases and schemas pass their value down to new child objects.
- **`MIN_DATA_RETENTION_TIME_IN_DAYS`** is an **account-level** parameter set by ACCOUNTADMIN. It sets a minimum.
- **Effective retention = MAX(`DATA_RETENTION_TIME_IN_DAYS`, `MIN_DATA_RETENTION_TIME_IN_DAYS`).**
- **AT | BEFORE** takes `TIMESTAMP =>`, `OFFSET =>` (seconds, negative = past), or `STATEMENT =>` (query ID).
  - `AT` includes the changes made at that point.
  - `BEFORE` shows data just before the given statement ran.
  - A point outside the retention period returns an error.
- **UNDROP** works on tables, schemas, and databases, and on other objects such as dynamic tables, Iceberg tables, and tags.
  - It **fails if an object with the same name already exists**. Rename that object first.
  - Use `SHOW TABLES HISTORY` to see dropped objects in the `dropped_on` column.
- **Changing retention:**
  - If you **reduce** it, data now outside the new window moves to Fail-safe.
  - If you **increase** it, data already in Time Travel is kept longer. Data already in Fail-safe isn't affected.
- When you drop a database or schema, child objects are kept for the **parent's** retention, even if their own setting is different. Drop the children first if you want their own retention to apply.
- Shared (imported) databases have **no** Time Travel for consumers.

**Exam traps**
- 90 days applies only to **permanent** objects on **Enterprise+**. Transient and temporary tables top out at 1 day on every edition.
- `MIN_DATA_RETENTION_TIME_IN_DAYS` doesn't change the stored `DATA_RETENTION_TIME_IN_DAYS` value. It only raises the effective retention.
- After Time Travel ends, the data is **not** user-accessible. It moves to Fail-safe, which only Snowflake can use.
- Creating a new table with a dropped table's name doesn't restore the old one.

**SQL example**
```sql
SELECT order_id, amount
FROM orders AT (OFFSET => -60*5);                 -- 5 minutes ago

SELECT order_id, amount
FROM orders BEFORE (STATEMENT => '01b2...-query-id');

ALTER TABLE orders SET DATA_RETENTION_TIME_IN_DAYS = 30;

DROP TABLE orders;
UNDROP TABLE orders;
```

**Docs**: https://docs.snowflake.com/en/user-guide/data-time-travel

### 5.1 Data collaboration and protection — Fail-safe

**Core idea**: Fail-safe is a **7-day**, last-resort recovery period that starts **after Time Travel ends**. Only **Snowflake** can recover the data, through a support case. Users can't query it.

**Key facts**
- **7 days**, not configurable.
- Applies only to **permanent** tables. **Transient and temporary tables have no Fail-safe** (0 days).
- Recovery is **best-effort** and done by Snowflake Support. It can take hours to days and is billed as serverless compute (`FAILSAFE_RECOVERY` service type).
- Fail-safe bytes **count toward storage costs**. This is why transient tables are cheaper for data you can easily reload.
- A long-running Time Travel query delays the move into Fail-safe.
- Viewing Fail-safe storage requires ACCOUNTADMIN.

| | Time Travel | Fail-safe |
|---|---|---|
| Who can access | You (SQL) | Snowflake Support only |
| Duration | 0–90 days (configurable) | 7 days (fixed) |
| Permanent tables | Yes | Yes |
| Transient / temporary tables | 0–1 day | **None** |

**Exam traps**
- Fail-safe isn't something you can query with `AT`/`BEFORE`.
- Maximum total protection for a permanent table on Enterprise is 90 days of Time Travel plus 7 days of Fail-safe, or **97 days**.

**Docs**: https://docs.snowflake.com/en/user-guide/data-failsafe · https://docs.snowflake.com/en/user-guide/tables-temp-transient

---

## 5.2 Data sharing capabilities

### 5.2 Data sharing capabilities — Provider, consumer, and reader accounts

**Core idea**: The **provider** owns the data and creates the share. ⚠️ **The consumer is a Snowflake account that imports the share. A reader account is a lightweight account that the provider creates for a consumer who doesn't have Snowflake.** The provider pays for all of it.

**Key facts**

| | Provider | Consumer (full account) | Reader account |
|---|---|---|---|
| Pays storage | Yes | No (for shared data) | No |
| Pays compute | For own queries | Own warehouse | **The provider pays** |
| Can load or modify data | Yes | Yes (own data only) | **No** |
| Can create shares | Yes | Yes | **No** |

- Reader accounts:
  - Created with `CREATE MANAGED ACCOUNT ... TYPE = READER` by ACCOUNTADMIN or a role with **CREATE ACCOUNT**.
  - Use the **same edition and region** as the provider.
  - Can consume data **only from the provider that created them**.
  - ⚠️ **Can't run INSERT, UPDATE, DELETE, MERGE, `COPY INTO <table>`, CREATE SHARE, or CREATE STAGE. Everything else is allowed, such as creating warehouses and querying.**
- Each provider can create **75 reader accounts** by default. A dropped reader account counts toward this limit for 7 days.
- Snowflake Support doesn't help reader-account users directly. The provider handles their support.
- Snowflake recommends a **resource monitor** on reader accounts, because the provider pays their compute costs.

**Exam traps**
- Reader account means the **provider pays compute**. A full consumer account pays its own compute.
- Reader accounts can't load data. They can only query what's shared with them.

**SQL example**
```sql
CREATE MANAGED ACCOUNT partner_reader
  ADMIN_NAME = 'partner_admin',
  ADMIN_PASSWORD = '<strong-password>',
  TYPE = READER;
```

**Docs**: https://docs.snowflake.com/en/user-guide/data-sharing-reader-create · https://docs.snowflake.com/en/user-guide/data-sharing-intro

### 5.2 Data sharing capabilities — Secure Data Sharing and direct shares

**Core idea**: A **share** is a named object that holds grants on database objects plus the list of consumer accounts. ⚠️ **A direct share is sharing account-to-account without a listing. It works only within the same region.**

**Key facts**
- **Shareable objects:**
  - Databases, schemas, tables, dynamic tables, external tables, and Iceberg tables.
  - **Secure** views, **secure** materialized views, semantic views, and **secure** UDFs.
  - Cortex Search services and certain models.
- "**By default, shares support only secure views.**" To share a regular view, the share needs `SECURE_OBJECTS_ONLY = FALSE`. Secure objects hide the view definition and stop data from leaking through the optimizer.
- Don't use `CURRENT_USER`/`CURRENT_ROLE` in shared secure views, because they aren't meaningful in the consumer's account. Use `CURRENT_ACCOUNT()` for per-consumer filtering.
- Creating a share requires ACCOUNTADMIN or the **CREATE SHARE** privilege. Importing a share requires ACCOUNTADMIN or **IMPORT SHARE** (plus CREATE DATABASE).
- There's no limit on the number of shares or consumers per share. ⚠️ **A consumer can create only one database per share.**
- One share can include objects from **multiple databases in the same account**, through secure views that reference other databases.
- Changes to shared tables appear **immediately**. New objects are **not** shared automatically until you grant them to the share.
- **Consumer limits on imported databases:**
  - Read-only, and consumers can't create objects in them.
  - **No cloning** and **no Time Travel**.
  - **Can't be replicated**.
  - Grant access to other roles with `GRANT IMPORTED PRIVILEGES`.
- **Cross-region or cross-cloud sharing** needs one of two approaches:
  1. A **listing with Cross-Cloud Auto-Fulfillment**, or
  2. **Replicate** the database and share to an account in the target region with a replication group, then `ALTER SHARE ... ADD ACCOUNTS` there.

**Exam traps**
- Direct shares are **same-region only**.
- Regular views fail on a default share. The error is "Non-secure object can only be granted to shares with secure_objects_only property set to false."
- Removing a consumer from a share immediately invalidates the database they created from it.

**SQL example**
```sql
-- Provider
CREATE SHARE sales_s;
GRANT USAGE ON DATABASE sales_db TO SHARE sales_s;
GRANT USAGE ON SCHEMA sales_db.public TO SHARE sales_s;
GRANT SELECT ON VIEW sales_db.public.v_sales_secure TO SHARE sales_s;
ALTER SHARE sales_s ADD ACCOUNTS = myorg.partner_acct;

-- Consumer
CREATE DATABASE sales_shared FROM SHARE provider_org.provider_acct.sales_s;
GRANT IMPORTED PRIVILEGES ON DATABASE sales_shared TO ROLE analyst;
```

**Docs**: https://docs.snowflake.com/en/user-guide/data-sharing-provider · https://docs.snowflake.com/en/user-guide/data-share-consumers · https://docs.snowflake.com/en/user-guide/secure-data-sharing-across-regions-platforms

### 5.2 Data sharing capabilities — Sharing and resharing

**Core idea**: ⚠️ **As a rule, consumers can't reshare data they received.** Current docs allow one narrow exception: if resharing is enabled, a direct share can be reshared to accounts **inside the consumer's own organization**.

**Key facts**
- "You can't reshare a direct share with accounts outside your organization."
- Resharing within the organization works only when it's enabled. Check the `resharing_settings` column in `SHOW DATABASES`.
- You can't grant imported objects directly to a new share. You'd have to build a secure view on top of them.
- Imported databases **can't be replicated**, so a consumer can't push them to another region either.

**Exam traps**
- The classic exam answer is "**consumers cannot reshare shared data**." Choose that unless an option mentions resharing within the same organization. *(Within-org resharing is newer and may not be reflected in COF-C03 questions. Verify.)*

**Docs**: https://docs.snowflake.com/en/user-guide/data-share-consumers · https://docs.snowflake.com/en/user-guide/data-sharing-provider

### 5.2 Data sharing capabilities — Data clean rooms

**Core idea**: A Snowflake Data Clean Room lets several parties combine and analyze their data **without exposing raw rows** to each other. Collaborators run approved **templates** (JinjaSQL queries) and get back **aggregated results** only.

**Key facts**
- "Collaborators can return aggregated results and insights, but can't directly query the raw data in the clean room."
- The current roles are **Owner** (creates the collaboration), **Data Provider** (supplies data and policies), and **Analysis Runner** (runs templates). Older docs and exam material use "provider" and "consumer."
- Clean rooms are built on the **Snowflake Native App Framework** and Secure Data Sharing. *(The current docs don't state this directly. Verify.)*
- ⚠️ **Editions: data providers need Enterprise Edition. Owners and analysis runners can use Standard. Activating results to another account needs Enterprise.**
- Two interfaces: the **Snowsight UI** (no code) and **developer APIs** (SQL/Python).
- The **analysis runner pays** for the analysis compute.
- Not available on **trial accounts**, in **government regions**, or in **VPS** deployments.

**Exam traps**
- A clean room is not "sharing a table with a consumer." ⚠️ **The consumer can't run arbitrary `SELECT *` queries, only approved templates.**

**Docs**: https://docs.snowflake.com/en/user-guide/cleanrooms/about · https://docs.snowflake.com/en/user-guide/cleanrooms/introduction

---

## 5.3 Marketplace and listings

### 5.3 Marketplace and listings — Snowflake Marketplace

**Core idea**: Snowflake Marketplace is Snowflake's public catalog where providers publish **listings** (data or apps) and any Snowflake customer can discover and get them. Data stays live and isn't copied into the consumer's account.

**Key facts**
- Available to all accounts on AWS, Azure, and GCP. Azure Government isn't supported yet.
- **To be a Marketplace provider:**
  - You need a **full account**. **Trial and Partner Access accounts** aren't eligible, and neither are **reader accounts**.
  - **ORGADMIN** must accept the **Provider and Consumer Terms**.
  - You need an approved **provider profile**.
- ⚠️ **Free private listings need no provider profile. Paid listings and any Marketplace listing need an approved provider profile.**
- Paid listings require a billing address in a supported country and a payout setup through Stripe.
- Consumers get data **instantly**, or by **request** for listings that need approval.

**Exam traps**
- A reader account can't publish to the Marketplace or create shares.
- Trial accounts can share privately but **can't** publish Marketplace listings or use auto-fulfillment.

**Docs**: https://docs.snowflake.com/en/collaboration/collaboration-marketplace-about · https://docs.snowflake.com/en/collaboration/provider-becoming

### 5.3 Marketplace and listings — Listings

**Core idea**: A **listing** wraps a data product (a **share** or a **Native App** application package) with metadata such as a title, description, sample queries, and usage terms. Compared with a direct share, a listing adds cross-region reach, monetization, and usage analytics.

**Key facts**

| Listing type | Audience | Free | Limited trial | Paid |
|---|---|---|---|---|
| **Private** | Specific named accounts, any region | Yes | — | Yes (the provider's organization must be enabled) |
| **Public (Marketplace)** | Any Snowflake customer | Yes | **Yes (Marketplace only)** | Yes |
| **Organizational** (Internal Marketplace) | Accounts in your own organization | Yes | — | No (no pricing plans) |

- **Limited trial:** the provider sets the trial period at **1 to 90 days**. Afterward, the consumer can request full access.
- **Paid:** available only in certain regions. Pricing plans and offers support multiple SKUs and per-consumer terms.
- ⚠️ **You can't convert a listing from one type to another, for example trial to paid.**
- **Listings vs direct shares:**
  - Listings work **across regions and clouds**.
  - They can be **public** or **paid**.
  - They provide consumer usage metrics and descriptive metadata.
- **Cross-Cloud Auto-Fulfillment:**
  - Snowflake automatically replicates the data product to the consumer's region.
  - The **provider pays** the replication and storage costs.
  - Refresh can be interval-based (1 minute to 8 days), schedule-based, or triggered.
  - Not available on trial accounts.
  - Has a default 10 TB size limit.
  - **Private listings can't be manually replicated**, so they must use auto-fulfillment.

**Exam traps**
- "Limited trial" exists only for **Marketplace (public)** listings.
- Cross-region **direct shares** don't exist. Use a listing with auto-fulfillment, or replication.
- The provider, not the consumer, pays for auto-fulfillment.

**Docs**: https://docs.snowflake.com/en/collaboration/collaboration-listings-about · https://docs.snowflake.com/en/collaboration/provider-listings-auto-fulfillment

### 5.3 Marketplace and listings — Native Apps

**Core idea**: The **Snowflake Native App Framework** lets a provider package **data and application logic** (SQL, stored procedures, UDFs, Streamlit UIs, and optionally containers) and distribute it through a listing. The consumer **installs the app inside their own account**, so their data never leaves their account.

**Key facts**
- **Provider:** builds the **application package** and publishes it as a listing, either on the **Marketplace** or as a **private** listing.
- **Consumer:** installs the **application**, a database object created in the consumer's account.
- An **application package** contains the data content, application logic, metadata, and **setup script**, plus **version and patch** information.
- **Required files:**
  - **`manifest.yml`**: configuration, plus the location of the setup script.
  - **Setup script**: SQL that runs on install and upgrade.
- **Streamlit** provides the app UI. **Snowpark Container Services** apps add a services specification file, an image repository, and a **compute pool** in the consumer account.
- Provider IP is protected. For container apps, query text in QUERY_HISTORY is redacted and the Query Profile is collapsed.
- Apps can be **free or paid** through listing pricing.
- Auto-fulfillment can distribute application packages to other regions.

**Exam traps**
- The app runs in the **consumer's** account, not the provider's.
- **Application package** (provider side) and **application** (consumer side) are different objects.
- The setup script runs **when the app is installed or upgraded**, not on every query.

**SQL example**
```sql
-- Provider
CREATE APPLICATION PACKAGE my_app_pkg;
-- Upload manifest.yml and setup_script.sql to a stage, then:
ALTER APPLICATION PACKAGE my_app_pkg
  REGISTER VERSION v1 USING '@my_app_pkg.stage_content.app_stage';

-- Consumer (after getting the listing)
CREATE APPLICATION my_app FROM APPLICATION PACKAGE my_app_pkg;
```

**Docs**: https://docs.snowflake.com/en/developer-guide/native-apps/native-apps-about

---

## Quick-review cheat sheet

1. **Time Travel retention:** Standard has 0–1 day. Enterprise+ permanent tables have **0–90 days**. Transient and temporary tables have **0–1 day on every edition**. The default is **1 day**.
2. **Effective retention = MAX(`DATA_RETENTION_TIME_IN_DAYS`, `MIN_DATA_RETENTION_TIME_IN_DAYS`)**. The MIN parameter is account-level and set by ACCOUNTADMIN.
3. **Fail-safe** is **7 days**, fixed, and Snowflake Support only. It applies to **permanent tables only**. Transient and temporary tables have **no Fail-safe**.
4. Time Travel query options are `AT | BEFORE` with `TIMESTAMP`, `OFFSET` (seconds, negative), or `STATEMENT` (query ID). `UNDROP` fails if the name is already taken.
5. **Zero-copy clone** shares micro-partitions and is independent after creation. Child objects keep grants, but the cloned container doesn't. Cloned tasks are **suspended**.
6. Clones **skip** internal named stages (unless `INCLUDE INTERNAL STAGES`), files in table stages, pipes on internal stages, and external tables.
7. **Database and share replication** work on **all editions**. **Failover groups, account-object replication, and Client Redirect** require **Business Critical+**.
8. A **replication group** is read-only. A **failover group** can be promoted to read-write with `ALTER FAILOVER GROUP ... PRIMARY`.
9. **Client Redirect** uses a connection URL in the form `<org>-<connection>.snowflakecomputing.com`. Fail over with `ALTER CONNECTION ... PRIMARY`.
10. **Secure Data Sharing** copies **no data**. Shares are **read-only**. The provider pays storage, and the consumer pays compute.
11. **Reader accounts** are for non-Snowflake customers. The **provider pays** compute. They can't load or modify data or create shares. The default limit is **75** per provider.
12. Shares allow **secure views only** by default (`SECURE_OBJECTS_ONLY = FALSE` overrides this). Consumers can create **one database per share**.
13. Imported (shared) databases support **no clone, no Time Travel, no replication**, and **no resharing** outside the consumer's organization.
14. **Direct shares are same-region only.** For cross-region or cross-cloud sharing, use a **listing with Cross-Cloud Auto-Fulfillment** (the provider pays) or **replicate the database and share**.
15. **Listings:** private or public (Marketplace). Access types are free, **limited trial (Marketplace only, 1–90 days)**, or paid. Free private listings need no provider profile, while Marketplace and paid listings need an approved one.
16. **Native Apps:** the provider builds an **application package** (manifest plus setup script, versions and patches). The consumer installs an **application** that runs in the **consumer's account**.
17. **Data Clean Rooms:** multi-party analysis through approved **templates** that return aggregated results with no raw-row access. Data providers need **Enterprise**.
