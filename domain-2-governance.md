# SnowPro Core (COF-C03) — Domain 2.0: Account Management and Data Governance

**Exam weighting: 20%**
Facts checked against docs.snowflake.com in December 2026. Snowflake changes often, so if a fact here disagrees with the live docs, trust the docs.

## Table of contents

- [2.1 Security model and principles](#21-security-model-and-principles)
  - [Access control models (DAC, RBAC) and the securable object hierarchy](#21-security-model--access-control-models-dac-rbac-and-the-securable-object-hierarchy)
  - [System-defined roles and the role hierarchy](#21-security-model--system-defined-roles-and-the-role-hierarchy)
  - [Functional roles: account roles, database roles, custom roles](#21-security-model--functional-roles-account-roles-database-roles-custom-roles)
  - [Secondary roles](#21-security-model--secondary-roles)
  - [Network policies and network rules](#21-security-model--network-policies-and-network-rules)
  - [Authentication (MFA, federated auth/SSO, OAuth, key-pair)](#21-security-model--authentication-mfa-federated-authsso-oauth-key-pair)
  - [Account identifiers](#21-security-model--account-identifiers)
  - [Logging and tracing (event tables)](#21-security-model--logging-and-tracing-event-tables)
- [2.2 Data governance features](#22-data-governance-features)
  - [Column-level security (masking policies, external tokenization)](#22-data-governance--column-level-security-masking-policies-external-tokenization)
  - [Row-level security (row access policies)](#22-data-governance--row-level-security-row-access-policies)
  - [Object tagging and tag-based masking](#22-data-governance--object-tagging-and-tag-based-masking)
  - [Privacy policies (aggregation, projection, differential privacy)](#22-data-governance--privacy-policies-aggregation-projection-differential-privacy)
  - [Trust Center](#22-data-governance--trust-center)
  - [Encryption key management and Tri-Secret Secure](#22-data-governance--encryption-key-management-and-tri-secret-secure)
  - [Alerts](#22-data-governance--alerts)
  - [Notifications (notification integrations)](#22-data-governance--notifications-notification-integrations)
  - [Replication and failover (governance angle)](#22-data-governance--replication-and-failover-governance-angle)
  - [Data lineage and access history](#22-data-governance--data-lineage-and-access-history)
  - [Edition requirements summary](#22-data-governance--edition-requirements-summary)
- [2.3 Monitoring and cost management](#23-monitoring-and-cost-management)
  - [Resource monitors](#23-monitoring--resource-monitors)
  - [Cost and warehouse monitoring](#23-monitoring--cost-and-warehouse-monitoring)
  - [Calculating virtual warehouse credit usage](#23-monitoring--calculating-virtual-warehouse-credit-usage)
  - [ACCOUNT_USAGE vs INFORMATION_SCHEMA](#23-monitoring--account_usage-vs-information_schema)
- [Quick-review cheat sheet](#quick-review-cheat-sheet)

---

## 2.1 Security model and principles

### 2.1 Security model — Access control models (DAC, RBAC) and the securable object hierarchy

**Core idea:** Snowflake combines several access control models. **DAC**: every object has an owner, and the owner can grant access to it. **RBAC**: privileges are granted to roles, and roles are granted to users. Users never get object privileges directly, except in the newer user-based model.

**Key facts**
- Models:
  - **DAC (Discretionary Access Control)**: "Each object has an owner, who can in turn grant access to that object."
  - **RBAC (Role-Based Access Control)**: privileges go to roles, and roles go to users. This is the main model.
  - **UBAC (User-Based Access Control)**: privileges are granted directly to users. They only take effect when the user's secondary roles are set to `ALL`.
- **Securable object hierarchy:** Organization → Account → Database → Schema → schema objects (tables, views, stages, functions, procedures, and so on). Warehouses, users, roles, and databases are **account-level** objects.
- **Ownership:** each object has exactly **one owning role**, by default the role that created it. `GRANT OWNERSHIP` transfers ownership to another role, which can be a database role.
- Privileges are **inherited upward**: a parent role gets every privilege of the roles granted to it. Owning a role does **not** give you that role's privileges.
- **Managed access schemas** (`CREATE SCHEMA ... WITH MANAGED ACCESS`): object owners **lose** the right to grant. Only the **schema owner** or a role with **MANAGE GRANTS** can grant privileges on the schema's objects, including future grants.
- **Future grants** (`ON FUTURE TABLES IN SCHEMA ...`) set the privileges new objects receive. If both the database and the schema define future grants for the same object type, the **schema-level grants win**. `ON ALL TABLES` covers **existing** tables only.

**Exam traps**
- In a managed access schema the object owner **cannot** grant on their own object.
- `GRANT ... ON ALL` does not cover tables created later. Use `ON FUTURE`.
- ACCOUNTADMIN is **"not a superuser role."** It can only see or manage an object if it, or a role below it, holds the needed privileges. This is why custom roles should roll up to SYSADMIN.

**SQL example**
```sql
CREATE SCHEMA finance.secure WITH MANAGED ACCESS;
GRANT SELECT ON FUTURE TABLES IN SCHEMA finance.secure TO ROLE analyst;
```

**Docs:** https://docs.snowflake.com/en/user-guide/security-access-control-overview · https://docs.snowflake.com/en/user-guide/security-access-control-configure

---

### 2.1 Security model — System-defined roles and the role hierarchy

**Core idea:** Every account comes with built-in admin roles arranged in a hierarchy. ACCOUNTADMIN sits at the top. It inherits SECURITYADMIN (grants), which inherits USERADMIN (users and roles). It also inherits SYSADMIN (warehouses, databases, objects). PUBLIC sits at the bottom and is granted to everyone.

```
                ACCOUNTADMIN
               /            \
        SECURITYADMIN      SYSADMIN
              |               |
          USERADMIN      (custom roles)
               \            /
                   PUBLIC

GLOBALORGADMIN / ORGADMIN: organization-level roles, outside the account hierarchy above
```

| Role | Purpose / key privilege |
|---|---|
| **GLOBALORGADMIN** | Organization-level tasks (account lifecycle, org usage). Exists only in the **organization account**. This is the recommended org role now. |
| **ORGADMIN** | Organization-level tasks from an ORGADMIN-enabled regular account. **Being phased out** for multi-account orgs, with at least 3 months' email notice before retirement. |
| **ACCOUNTADMIN** | Top account role. Includes SYSADMIN and SECURITYADMIN. Grant to few users. |
| **SECURITYADMIN** | Holds the global **MANAGE GRANTS** privilege, so it can grant or revoke any privilege. Parent of USERADMIN. |
| **USERADMIN** | Has **CREATE USER** and **CREATE ROLE**. |
| **SYSADMIN** | Creates warehouses, databases, and other objects. Custom roles should roll up to it. |
| **PUBLIC** | Automatically granted to every user and every role. Objects it owns are available to everyone. |

**Key facts**
- ACCOUNTADMIN best practices:
  - Assign it to **at least two users**. Otherwise Snowflake's password recovery can take **up to two business days**.
  - Require **MFA** for those users.
  - **Don't** make it anyone's default role.
  - **Don't** use it to create objects or run automated scripts.
- ORGADMIN facts:
  - The first account in an organization has it enabled by default.
  - Enable it in another account with `ALTER ACCOUNT <name> SET IS_ORG_ADMIN = TRUE`.
  - By default, up to **8 accounts** can have it.
  - Reader accounts can't have it.
- MANAGE GRANTS lets SECURITYADMIN grant privileges, but **not create objects**.

**Exam traps**
- SECURITYADMIN, not USERADMIN, holds MANAGE GRANTS. USERADMIN only creates users and roles.
- SYSADMIN does **not** inherit SECURITYADMIN or USERADMIN. They are separate branches under ACCOUNTADMIN.
- If a custom role is **not** granted to SYSADMIN, even ACCOUNTADMIN can't modify or drop the objects it owns.
- Older study material treats ORGADMIN as the org role. The current docs recommend **GLOBALORGADMIN** in the organization account.

**Docs:** https://docs.snowflake.com/en/user-guide/security-access-control-overview · https://docs.snowflake.com/en/user-guide/security-access-control-considerations · https://docs.snowflake.com/en/user-guide/organization-administrators

---

### 2.1 Security model — Functional roles: account roles, database roles, custom roles

**Core idea:** Snowflake's recommended design uses two layers of roles:
- **Access roles** hold privileges on specific objects.
- **Functional roles** map to job functions (for example, ANALYST). Access roles are granted to functional roles, and the top functional roles are granted to SYSADMIN.

Database roles are scoped to one database and are useful for sharing.

**Key facts**
- **Account roles:** grant privileges anywhere in the account. Can be activated in a session with `USE ROLE`.
- **Database roles:** privileges are limited to **one database**. They **cannot be activated directly** in a session. Grant them to account roles, or to a share.
- **Custom roles:** created by USERADMIN (or any role with CREATE ROLE). Recommended workflow:
  1. Create the role.
  2. Grant privileges to it.
  3. Grant it to users.
  4. Grant it to a parent role, ideally rolling up to SYSADMIN.
- Granting a role `WITH GRANT OPTION` also lets the grantee grant that role to others.
- Other role types exist: application roles (Native Apps), instance roles, and service roles.
- Database role limitations:
  - "Account roles cannot be granted to database roles."
  - A database role granted to a **share** can't have other database roles granted to it.

**Exam traps**
- `USE ROLE <database_role>` fails. Database roles must be granted to an account role first.
- Don't mix account-management privileges and object privileges in one custom role.

**SQL example**
```sql
CREATE DATABASE ROLE sales_db.reader;
GRANT SELECT ON ALL TABLES IN SCHEMA sales_db.public TO DATABASE ROLE sales_db.reader;
GRANT DATABASE ROLE sales_db.reader TO ROLE analyst;
GRANT ROLE analyst TO ROLE sysadmin;
```

**Docs:** https://docs.snowflake.com/en/user-guide/security-access-control-overview · https://docs.snowflake.com/en/user-guide/security-access-control-considerations

---

### 2.1 Security model — Secondary roles

**Core idea:** A session has exactly **one primary role** and **any number of secondary roles**. Privileges from all active roles combine for reads and DML. Only the **primary** role can authorize `CREATE` statements, and the primary role owns what gets created.

**Key facts**
- Syntax: `USE SECONDARY ROLES { ALL | NONE | role1 [, role2 ...] }`.
- `ALL` is re-evaluated **for each statement**, so newly granted roles apply without reissuing the command.
- The `DEFAULT_SECONDARY_ROLES` user property **defaults to `('ALL')`**, so every granted role is active as a secondary role at login.
- Privileges granted directly to users (UBAC) only work when secondary roles are `ALL`.

**Exam traps**
- Secondary roles do **not** authorize object creation. Only the primary role does.
- `NONE` means all authorization comes from the primary role.

**Docs:** https://docs.snowflake.com/en/sql-reference/sql/use-secondary-roles · https://docs.snowflake.com/en/sql-reference/sql/create-user

---

### 2.1 Security model — Network policies and network rules

**Core idea:** A **network policy** controls **inbound** access to Snowflake using allowed and blocked lists. **Network rules** are schema-level objects that group identifiers of one type: IPv4/IPv6 ranges, VPC endpoint IDs, or Azure Private Link IDs. A rule does not allow or block anything by itself. The policy decides whether each rule is on its allowed list or its blocked list.

**Key facts**
- Available on **all editions**.
- A policy does nothing until it is **activated** at one of three levels:
  - account: `ALTER ACCOUNT SET NETWORK_POLICY`
  - user: `ALTER USER ... SET NETWORK_POLICY`
  - security integration
- **Precedence, most specific wins:** security integration > user > account.
- Only **one active policy per level**. Activating a new one replaces the old one.
- If an identifier is in **both** lists, the **blocked list wins**.
- Adding a rule to the allowed list implicitly **blocks every other identifier of that type**.
- Your current IP must be in the allowed list, or activation fails. This protects you from locking yourself out.
- Rules are created with `MODE = INGRESS` and `TYPE = IPV4 | IPV6 | AWSVPCEID | AZURELINKID ...`.
- Private-endpoint rules (AWSVPCEID, AZURELINKID) override IP rules for private connectivity requests.
- For new policies, use network rules (`ALLOWED_NETWORK_RULE_LIST`, `BLOCKED_NETWORK_RULE_LIST`) rather than the legacy `ALLOWED_IP_LIST` and `BLOCKED_IP_LIST`.
- Privileges:
  - Create a network rule: CREATE NETWORK RULE on the schema.
  - Create a network policy: **SECURITYADMIN** or higher, or the global CREATE NETWORK POLICY privilege.
  - Activate at account level: SECURITYADMIN or higher, or ATTACH POLICY.
- **Outbound** traffic is controlled by **external network access**, not network policies.

**Exam traps**
- A user-level policy **overrides** the account-level policy. The two are not combined.
- Network policies are inbound only.
- Blocked beats allowed.

**SQL example**
```sql
CREATE NETWORK RULE corp_ips MODE = INGRESS TYPE = IPV4 VALUE_LIST = ('192.168.1.0/24');
CREATE NETWORK POLICY corp_policy ALLOWED_NETWORK_RULE_LIST = ('corp_ips');
ALTER ACCOUNT SET NETWORK_POLICY = corp_policy;
```

**Docs:** https://docs.snowflake.com/en/user-guide/network-policies

---

### 2.1 Security model — Authentication (MFA, federated auth/SSO, OAuth, key-pair)

**Core idea:**
- **MFA** adds a second factor to password logins.
- **Federated auth / SSO** hands authentication to an external identity provider (IdP).
- **OAuth** gives apps tokens instead of passwords.
- **Key-pair** auth uses an RSA key pair. It is the standard choice for service accounts and programs.

All four are available on **all editions**.

| Method | Key facts |
|---|---|
| **MFA** | For **human** users who log in with a password. Methods: **passkeys (recommended)**, authenticator apps (TOTP), **Duo**. Snowflake is moving to require MFA for all password sign-ins. Accounts created after the 2024_08 bundle require MFA enrollment by default. Enforce it with **authentication policies** (`MFA_ENROLLMENT = 'REQUIRED'`). Optional token caching (`ALLOW_CLIENT_MFA_CACHING`) keeps tokens valid up to **4 hours**. Admin lockout recovery: `MINS_TO_BYPASS_MFA`. |
| **Federated / SSO** | Snowflake is the **service provider (SP)**. The external **IdP** authenticates the user. Supports **SAML 2.0** (`TYPE = SAML2` security integration) and **OIDC**. **Okta** and **Microsoft Entra ID** have native support. Others (Google Workspace, OneLogin, PingOne) need a custom app. Logging out of Snowflake ends only that session. If the IdP session expires, existing Snowflake sessions stay open. |
| **OAuth** | Two types. **Snowflake OAuth** (`TYPE = OAUTH`): Snowflake is the authorization server, uses the code-grant flow, needs a browser, partner clients are Tableau and Looker. **External OAuth** (`TYPE = EXTERNAL_OAUTH`): an external server (Okta, Entra ID, ...) issues tokens, no browser needed, best for programmatic clients. Drivers use `authenticator = oauth`. Snowflake OAuth access token: default **600 s (10 min)**, range 60–3600 s. Refresh token: default **90 days**. **ACCOUNTADMIN, SECURITYADMIN, ORGADMIN, and GLOBALORGADMIN are blocked by default.** |
| **Key-pair** | **Minimum 2048-bit RSA** key. Encrypted private key recommended (AES-256). The public key is set on the user (`RSA_PUBLIC_KEY`, or the newer named `ADD KEY PAIR`). **Rotation:** two slots, `RSA_PUBLIC_KEY` and `RSA_PUBLIC_KEY_2`, allow zero-downtime rotation. Verify with the `RSA_PUBLIC_KEY_FP` fingerprint in `DESC USER`. |

**Key facts**
- User `TYPE`:
  - `PERSON` (default): a human user.
  - `SERVICE`: a program. No password login.
  - `LEGACY_SERVICE`: a program that allows passwords. Being deprecated.
- Login method is recorded in `LOGIN_HISTORY.FIRST_AUTHENTICATION_FACTOR`, for example `OAUTH_ACCESS_TOKEN`.
- SAML2, OIDC, and OAuth security integrations can be **replicated** and failed over.

**Exam traps**
- Snowflake OAuth vs External OAuth: the question is *who issues the token*.
- MFA targets humans. Service users should use key-pair, OAuth, or similar.
- SSO does **not** require MFA by default. You need an authentication policy with `ENFORCE_MFA_ON_EXTERNAL_AUTHENTICATION`.

**SQL example**
```sql
ALTER USER etl_svc SET RSA_PUBLIC_KEY_2 = 'MIIBIjANBgkqh...';  -- rotate: add new key
ALTER USER etl_svc UNSET RSA_PUBLIC_KEY;                       -- then drop old one
```

**Docs:** https://docs.snowflake.com/en/user-guide/security-mfa · https://docs.snowflake.com/en/user-guide/admin-security-fed-auth-overview · https://docs.snowflake.com/en/user-guide/oauth-intro · https://docs.snowflake.com/en/sql-reference/sql/create-security-integration-oauth-snowflake · https://docs.snowflake.com/en/user-guide/key-pair-auth

---

### 2.1 Security model — Account identifiers

**Core idea:** An account has two kinds of identifier:
- The **preferred** form, `orgname-accountname`, is chosen by you and readable.
- The **legacy** form is the **account locator**, a random string Snowflake assigns, sometimes followed by region and cloud.

**Key facts**

| | Org + account name (preferred) | Account locator (legacy) |
|---|---|---|
| Example | `myorg-account123` | `xy12345.us-east-2.aws` |
| URL | `myorg-account123.snowflakecomputing.com` | `xy12345.us-east-2.aws.snowflakecomputing.com` |
| In SQL / sharing / replication | `myorg.account123` (**period**) | locator (+ region) |
| Changeable? | Yes, account can be renamed | **No**, fixed at creation |

- Account names: unique within the org, start with a letter, may use underscores, **no hyphens**. Snowflake also accepts a hyphenated version of any underscored name, for features like Okta SSO and SCIM that reject underscores.
- Org names: letters and numbers only.
- Some regions need no extra locator segments. Others need region, cloud, and (for government regions) compliance segments.
- China (Ningxia) uses `snowflakecomputing.cn`.

**Exam traps**
- Use a **hyphen** in URLs and connectors, and a **period** in SQL and data sharing.
- Locators can't be changed. Account names can.

**Docs:** https://docs.snowflake.com/en/user-guide/admin-account-identifier

---

### 2.1 Security model — Logging and tracing (event tables)

**Core idea:** Logs, traces, and metrics from UDFs, stored procedures, Streamlit apps, and similar code go into an **event table**. An event table is a special table with **predefined columns** that follow the OpenTelemetry data model.

**Key facts**
- Default event table: **`SNOWFLAKE.TELEMETRY.EVENTS`**. It is active unless you set another one.
- Custom event tables:
  - Create with `CREATE EVENT TABLE`. Don't specify columns; they are predefined.
  - Activate with `ALTER ACCOUNT SET EVENT_TABLE = ...` or `ALTER DATABASE ... SET EVENT_TABLE`.
  - A database-level event table **overrides** the account-level one. Database-level association requires **Enterprise**.
- Telemetry levels:
  - `LOG_LEVEL`: DEBUG, INFO, WARN, ERROR, FATAL, OFF. **Effective OFF if unset.**
  - `TRACE_LEVEL`: ALWAYS, ON_EVENT, OFF.
  - `METRIC_LEVEL`: ALL, NONE.
- Object hierarchy for levels: account → database → schema → object. The lower level overrides the higher one.
- If both a session value and an object value are set, the **more verbose** one wins.
- Application roles `EVENTS_VIEWER` and `EVENTS_ADMIN` control access to the default table and its view.
- Event tables are **not replicated**.
- Telemetry collection **costs** credits (serverless).

**Exam traps**
- Nothing is collected unless an event table is active **and** the relevant level is above OFF.
- Event tables are skipped during replication.

**Docs:** https://docs.snowflake.com/en/developer-guide/logging-tracing/event-table-setting-up · https://docs.snowflake.com/en/developer-guide/logging-tracing/telemetry-levels

---

## 2.2 Data governance features

### 2.2 Data governance — Column-level security (masking policies, external tokenization)

**Core idea:** A **masking policy** is a schema-level object that rewrites a column's value **at query time**, based on context such as `CURRENT_ROLE()`. The stored data never changes. **External tokenization** is different: data is tokenized **before or during load**, then detokenized at query time through an **external function** that calls a third-party provider.

**Key facts**
- **Enterprise Edition or higher.**
- A policy has **one data type**, conditions (`CURRENT_ROLE`, `INVOKER_ROLE`, `IS_ROLE_IN_SESSION`, mapping tables), and masking functions. It can be applied to any column of that type, in **tables or views**.
- **Conditional masking:** extra arguments let other columns decide whether to mask.
- The policy applies **wherever** the column appears: SELECT, JOIN, WHERE, GROUP BY, and ORDER BY.
- One policy per column. Swap it in one statement with `SET MASKING POLICY ... FORCE`. Unsetting first and then setting briefly exposes the data.
- Privileges:
  - CREATE MASKING POLICY on the schema.
  - APPLY on the policy, or the global **APPLY MASKING POLICY**.
- **Segregation of duties:** by default, table owners **can't** unset policies or see masked data.
- Management models: centralized (security team), hybrid, or decentralized.
- A column **can't** appear in both a masking policy signature and a row access policy signature.
- A **direct** column masking policy **overrides** a tag-based one.

**Exam traps**
- Masking is dynamic. Nothing is masked on disk.
- External tokenization stores tokenized data and needs external functions.
- Owning a table does **not** let you see past its masking policy.

**SQL example**
```sql
CREATE MASKING POLICY email_mask AS (val STRING) RETURNS STRING ->
  CASE WHEN CURRENT_ROLE() IN ('PII_READER') THEN val ELSE '*****' END;
ALTER TABLE customers MODIFY COLUMN email SET MASKING POLICY email_mask;
```

**Docs:** https://docs.snowflake.com/en/user-guide/security-column-intro

---

### 2.2 Data governance — Row-level security (row access policies)

**Core idea:** A **row access policy** is a schema-level object whose expression `RETURNS BOOLEAN`. Snowflake applies it to every row at query time and returns only rows where it is TRUE. It often looks up a **mapping table** of role → region or similar.

**Key facts**
- **Enterprise Edition or higher.**
- The policy is evaluated **using the policy owner's role**, not the querying role.
- If a table has both kinds of policy, the **row access policy is evaluated first**, then masking.
- One policy can be applied to many tables and views.
- Keep mapping tables in the **same database** as the protected table. External tables can't be mapping tables.
- Row access policies do **not** prevent INSERTs, or UPDATE/DELETE of rows the user can see.
- Privileges:
  - CREATE ROW ACCESS POLICY on the schema.
  - Global **APPLY ROW ACCESS POLICY**, or OWNERSHIP on the table plus APPLY on the policy.
- Future grants of row access policy privileges are **not** supported.

**Exam traps**
- Order is row access first, then masking.
- Row access policies filter reads only. They don't block writes.

**SQL example**
```sql
CREATE ROW ACCESS POLICY region_rap AS (region STRING) RETURNS BOOLEAN ->
  EXISTS (SELECT 1 FROM gov.region_map m
          WHERE m.role_name = CURRENT_ROLE() AND m.region = region);
ALTER TABLE sales ADD ROW ACCESS POLICY region_rap ON (region);
```

**Docs:** https://docs.snowflake.com/en/user-guide/security-row-intro

---

### 2.2 Data governance — Object tagging and tag-based masking

**Core idea:** A **tag** is a schema-level key–value label (value is always a **string**) that you attach to objects or columns, for example `pii = 'email'`. You use tags to classify, track, and report on data, for instance for cost attribution. **Tag-based masking** attaches a masking policy to a tag, so every column with that tag (and a matching data type) is masked automatically.

**Key facts**
- Edition:
  - Basic tagging works on **all editions**.
  - **Tag-based masking** and **tag propagation** need **Enterprise+**.
- Limits:
  - Up to **50 tags per object**.
  - The columns of one table share a separate limit of **50 tags** combined.
- **Inheritance:** a tag on a database or schema applies to its tables and views. A tag on a table applies to its columns.
- **Propagation** (Enterprise): tags can follow object dependencies (a view on a tagged table) or data movement (CTAS).
- Tag-based masking rules:
  - A tag can hold **one masking policy per data type**.
  - A **direct** column policy **overrides** a tag-based policy.
  - You can't assign masking policies to **system tags**.
  - You can't drop a tag or policy while the policy is assigned to a tag.
- System tags plus **sensitive data classification** (Enterprise) can tag columns automatically.
- Privileges: CREATE TAG on the schema. **APPLY TAG** (global) for setting tags on the account. Future grants on tags are not supported.
- Monitoring views: `TAG_REFERENCES` in ACCOUNT_USAGE and INFORMATION_SCHEMA, `TAG_REFERENCES_WITH_LINEAGE`, and `POLICY_REFERENCES`.

**Exam traps**
- Tagging alone works on Standard edition. Masking by tag needs Enterprise.
- ⚠️ **One policy per data type per tag, not one policy per tag.**

**SQL example**
```sql
CREATE TAG gov.tags.pii;
ALTER TAG gov.tags.pii SET MASKING POLICY email_mask;
ALTER TABLE customers MODIFY COLUMN email SET TAG gov.tags.pii = 'email';
```

**Docs:** https://docs.snowflake.com/en/user-guide/object-tagging/introduction · https://docs.snowflake.com/en/user-guide/tag-based-masking-policies

---

### 2.2 Data governance — Privacy policies (aggregation, projection, differential privacy)

**Core idea:** These policies let people analyze sensitive data, often shared data or clean rooms, without seeing individual rows:
- **Aggregation policies** force queries to aggregate into groups of a minimum size.
- **Projection policies** stop a column from appearing in query output, while it can still be used in filters.
- **Differential privacy** adds statistical noise and tracks a per-user **privacy budget**.

All three need **Enterprise Edition or higher**.

| Policy | What it enforces | Key details |
|---|---|---|
| **Aggregation** | Every group in the result has ≥ `MIN_GROUP_SIZE` rows (or entities, if an entity key is used) | Smaller groups are merged into a **remainder group** whose GROUP BY key is NULL. Allowed functions: AVG, COUNT (incl. DISTINCT), HLL, SUM. Blocked: ROLLUP/CUBE/GROUPING SETS, window functions, recursive CTEs, CAST. One policy per table or view. |
| **Projection** | A column can't appear in the **final SELECT output** | `PROJECTION_CONSTRAINT(ALLOW => false)`. The column **can still be used in WHERE and joins**. Projecting it errors, or returns NULL with `ENFORCEMENT => 'NULLIFY'`. One policy per column. |
| **Differential privacy** (privacy policy) | Noisy aggregates only; **`SELECT *` is blocked** | **Privacy budget** limits cumulative privacy loss per user or group. Once it's spent, queries fail until it refreshes. **Privacy domains** describe column value ranges. `COUNT(*)` of the table is exact (row count is treated as public). |

**Exam traps**
- A projection policy does **not** stop a column being used in filters. Values can leak through joins.
- An aggregation policy returns a NULL-keyed remainder group rather than an error.
- Don't confuse these with masking policies, which change values rather than restrict query shape.

**SQL example**
```sql
CREATE AGGREGATION POLICY min5 AS () RETURNS AGGREGATION_CONSTRAINT ->
  AGGREGATION_CONSTRAINT(MIN_GROUP_SIZE => 5);
ALTER TABLE patients SET AGGREGATION POLICY min5;
```

**Docs:** https://docs.snowflake.com/en/user-guide/aggregation-policies · https://docs.snowflake.com/en/user-guide/projection-policies · https://docs.snowflake.com/en/user-guide/diff-privacy/differential-privacy-overview

---

### 2.2 Data governance — Trust Center

**Core idea:** Trust Center is a Snowsight feature that scans your account against security recommendations and reports **findings**. There are two kinds:
- **Violations:** persistent configuration gaps you can fix.
- **Detections:** one-time events, such as a suspicious login.

You can set up notifications for findings.

**Key facts**

| Scanner package | Default | Notes |
|---|---|---|
| **Security Essentials** | **On, can't be disabled** | Checks MFA for password users, account network policy, and event table setup. **No serverless cost** on its fixed schedule. |
| **CIS Benchmarks** | Off | Checks the account against the Center for Internet Security Snowflake Benchmark. Runs daily. |
| **Threat Intelligence** | Off | Looks for password-only logins, auth failures, dormant users, and unusual IPs. Runs daily. |
| AI Security / Data Security | Off | Newer packages. |

- Scanners other than Security Essentials' fixed schedule incur **serverless compute** cost.
- Access is through application roles, granted by ACCOUNTADMIN:
  - `SNOWFLAKE.TRUST_CENTER_ADMIN`: manage scanners and violations.
  - `SNOWFLAKE.TRUST_CENTER_VIEWER`: view only.
- Not supported in **reader accounts**.

**Exam traps**
- Security Essentials is free and always on. The other packages are opt-in and billed as serverless.

**Docs:** https://docs.snowflake.com/en/user-guide/trust-center/overview

---

### 2.2 Data governance — Encryption key management and Tri-Secret Secure

**Core idea:** All data is **always encrypted** (at rest and in transit) by default, at no extra cost. Snowflake manages keys in a **hierarchy** so that each key protects only a small amount of data, and it rotates keys automatically. **Tri-Secret Secure** adds a customer-managed key, so data can't be decrypted without both Snowflake's key and yours.

**Key facts**
- **Hierarchical key model, 4 levels:** **root key → account master keys → table master keys → file keys**.
  - Each parent key wraps (encrypts) the keys below it.
  - The root key is stored in a cloud **HSM**.
- **Key rotation:** automatic. Snowflake-managed keys are rotated when **more than 30 days old**. Retired keys only decrypt existing data; they don't encrypt new data.
- **Periodic rekeying** (**Enterprise+**, opt-in):
  - When a retired key is **more than 1 year old**, Snowflake re-encrypts the data with a new key.
  - Time Travel and Fail-safe periods are unaffected.
  - Rekeyed files in Fail-safe add **7 days** of extra storage charges.
- **Tri-Secret Secure** (**Business Critical+**):
  - Snowflake's key + a **customer-managed key (CMK)** in AWS KMS, Azure Key Vault, or Google Cloud KMS = a **composite master key**.
  - Register the CMK yourself (`SYSTEM$REGISTER_CMK_INFO`, ...), then **Snowflake Support activates** it.
  - If you revoke the CMK, Snowflake **can't decrypt** your data. Snowflake tolerates up to **10 minutes** of key unavailability before data operations stop.

**Exam traps**
- Rotation (every 30 days, all editions) is not rekeying (keys older than 1 year, Enterprise+).
  - **Key rotation** (automatic, all editions): every 30 days Snowflake starts encrypting new data with a new key. The old key is retired but still decrypts the old data.
  - **Periodic rekeying** (Enterprise+, you turn it on): once a retired key is more than 1 year old, Snowflake re-encrypts that old data with a fresh key, so the old key isn't needed any more.
- Tri-Secret Secure is **Business Critical**, not Enterprise.

**Docs:** https://docs.snowflake.com/en/user-guide/security-encryption-manage · https://docs.snowflake.com/en/user-guide/security-encryption-tss · https://docs.snowflake.com/en/user-guide/intro-editions

---

### 2.2 Data governance — Alerts

**Core idea:** An **alert** is a schema-level object with three parts:
- a **condition**, usually a SELECT or other query;
- an **action**, usually sending a notification;
- a **schedule**: every N minutes, or a CRON expression.

When the condition returns rows, the action runs.

**Key facts**
- Two kinds:
  - **Scheduled alerts** evaluate all data.
  - **New-data alerts** evaluate only newly inserted rows. They need change tracking and allow no joins or CTEs.
- Compute: **serverless** (scales up to the equivalent of XXLARGE) or a **user-specified warehouse**. A warehouse run bills at least 1 minute, so serverless is recommended for infrequent alerts.
- Privileges:
  - Global **EXECUTE ALERT**, which only ACCOUNTADMIN can grant.
  - CREATE ALERT on the schema.
  - USAGE on the warehouse, or **EXECUTE MANAGED ALERT** for serverless.
- **New alerts start suspended.** Run `ALTER ALERT ... RESUME` to start one.
- `SUSPEND_ALERT_AFTER_NUM_FAILURES` auto-suspends an alert after repeated failures.
- `EXECUTE ALERT` runs one manual check (scheduled alerts only).
- History: `INFORMATION_SCHEMA.ALERT_HISTORY()` table function and the `ACCOUNT_USAGE.ALERT_HISTORY` view.

**Exam traps**
- ⚠️ **Forgetting to RESUME the alert. It won't run until you do.**
- Alerts (your own SQL condition) are different from resource monitor notifications (credit thresholds) and budgets.

**SQL example**
```sql
CREATE ALERT gov.alerts.big_load
  SCHEDULE = '60 MINUTE'
  IF (EXISTS (SELECT 1 FROM raw.loads WHERE row_count > 1000000))
  THEN CALL SYSTEM$SEND_EMAIL('email_int', 'me@corp.com', 'Big load', 'Check raw.loads');
ALTER ALERT gov.alerts.big_load RESUME;
```

**Docs:** https://docs.snowflake.com/en/user-guide/alerts

---

### 2.2 Data governance — Notifications (notification integrations)

**Core idea:** A **notification integration** is an account-level object that connects Snowflake to an external messaging service. Alerts, tasks, pipes, budgets, and similar features use it to send messages out.

**Key facts**
- Destinations:
  - **Email.**
  - **Cloud queues:** Amazon **SNS**, Azure **Event Grid**, Google **Pub/Sub**. These also support **inbound** use, for example auto-ingest events.
  - **Webhooks:** Slack, Microsoft Teams, PagerDuty, and others.
- Email integrations (`TYPE = EMAIL`):
  - `ALLOWED_RECIPIENTS` holds up to **50** addresses.
  - Every recipient must be a **user in the account with a verified email**.
  - ⚠️ **If any recipient isn't on the allowed list, no email is sent to anyone.**
- Default subject is "Snowflake Email Notification", max **256** characters. Email body: 1–128,000 characters.
- Send functions:
  - `SYSTEM$SEND_EMAIL(integration, recipients, subject, body)`.
  - `SYSTEM$SEND_SNOWFLAKE_NOTIFICATION(...)`, for webhooks, queues, and email.
- Privileges: **CREATE INTEGRATION** (ACCOUNTADMIN by default) or CREATE NOTIFICATION INTEGRATION.
- History: the `INFORMATION_SCHEMA.NOTIFICATION_HISTORY()` table function.

**Exam traps**
- Email only goes to **verified** users of the account, not arbitrary external addresses.

**Docs:** https://docs.snowflake.com/en/user-guide/notifications/about-notifications · https://docs.snowflake.com/en/sql-reference/sql/create-notification-integration-email · https://docs.snowflake.com/en/user-guide/email-stored-procedures

---

### 2.2 Data governance — Replication and failover (governance angle)

**Core idea:** **Replication groups** copy a set of objects, as one consistent unit, to other accounts in the same organization. The copies are **read-only**. **Failover groups** do the same but can be **promoted** to read-write for disaster recovery. For governance, the point is that users, roles, grants, policies, and network policies can be replicated, so security stays consistent across regions and clouds.

**Key facts**
- **Database and share replication: all editions.**
- **Account-object replication** (users, roles, grants, network policies, integrations, resource monitors, ...) and **failover/failback** need **Business Critical+**.
- **Client Redirect** (connection objects that point to the active primary) also needs **Business Critical+**.
- Replicated governance objects include:
  - masking, row access, tag-based masking, password, and session policies;
  - **tags**;
  - roles, including their hierarchy;
  - grants, only if both the grantor and grantee roles and the object are replicated.
- **Not replicated:** temporary tables, external tables, hybrid tables, **event tables**, inbound shares, and the REPLICATE and FAILOVER privileges.
- Replicated users and roles are read-only in the target, so manage them in the source account.
- Schedule refreshes with `REPLICATION_SCHEDULE`. Only one refresh runs at a time, and the target receives only changes since the last refresh.

**Exam traps**
- Replicating a database works on Standard. **Failing over** requires Business Critical.
- Secondaries are read-only until promoted.

**SQL example**
```sql
CREATE FAILOVER GROUP gov_fg
  OBJECT_TYPES = USERS, ROLES, NETWORK POLICIES, DATABASES
  ALLOWED_DATABASES = sales_db
  ALLOWED_ACCOUNTS = myorg.dr_account
  REPLICATION_SCHEDULE = '10 MINUTE';
```

**Docs:** https://docs.snowflake.com/en/user-guide/account-replication-intro · https://docs.snowflake.com/en/user-guide/intro-editions

---

### 2.2 Data governance — Data lineage and access history

**Core idea:**
- **Data lineage** in Snowsight (Lineage tab) shows how data flows between objects, **upstream** (sources) and **downstream** (targets), down to column level.
- **Access history** (`ACCOUNT_USAGE.ACCESS_HISTORY`) records, for each query, which objects and columns were read or written, and which policies were applied.

**Key facts**
- Both need **Enterprise Edition or higher**.
- Lineage captures:
  - **Data movement:** COPY INTO, CTAS, CLONE, INSERT ... SELECT, MERGE, UPDATE.
  - **Object dependencies**, such as a view on a table.
  - **Column lineage** between table-like objects.
- Lineage is kept for **1 year**.
- Lineage privileges: **VIEW LINEAGE**, which PUBLIC has by default, plus a privilege on the object. REFERENCES is enough to see lineage without data access.
- Programmatic lineage: `SNOWFLAKE.CORE.GET_LINEAGE`.
- Lineage limits: nothing shown for shared databases, the SNOWFLAKE database, or deleted tables. Stored-procedure data movement is not tracked.
- `ACCESS_HISTORY` columns:
  - `direct_objects_accessed` (named in the query);
  - `base_objects_accessed` (underlying sources);
  - `objects_modified` (writes, including **column lineage**);
  - `policies_referenced` (masking and row access policies applied);
  - `object_modified_by_ddl`.
- One row per SQL statement.

**Exam traps**
- `direct` means what the query named (for example, a view). `base` means the underlying tables.
- Access history is the audit and compliance answer for "who read PII column X?"

**Docs:** https://docs.snowflake.com/en/user-guide/ui-snowsight-lineage · https://docs.snowflake.com/en/user-guide/access-history

---

### 2.2 Data governance — Edition requirements summary

| Feature | Minimum edition |
|---|---|
| Network policies, MFA, SSO, OAuth, key-pair | Standard |
| Object tagging (basic) | Standard |
| Database and share replication | Standard |
| Masking policies, external tokenization | **Enterprise** |
| Row access policies | **Enterprise** |
| Tag-based masking, tag propagation, classification | **Enterprise** |
| Aggregation, projection, and differential privacy policies | **Enterprise** |
| Access history, data lineage | **Enterprise** |
| Periodic rekeying | **Enterprise** |
| Multi-cluster warehouses; Time Travel up to 90 days (Standard: 1 day) | **Enterprise** |
| Tri-Secret Secure | **Business Critical** |
| Private connectivity (PrivateLink) | **Business Critical** |
| Failover/failback, Client Redirect, account-object replication | **Business Critical** |
| HIPAA / PCI DSS support | **Business Critical** |

**Docs:** https://docs.snowflake.com/en/user-guide/intro-editions

---

## 2.3 Monitoring and cost management

### 2.3 Monitoring — Resource monitors

**Core idea:** A **resource monitor** tracks credits used by **user-managed virtual warehouses** against a quota. When usage reaches a percentage of the quota, it can notify you or suspend warehouses. It is a guardrail for warehouse spend.

**Key facts**
- **Only ACCOUNTADMIN can create** resource monitors. It can grant MONITOR or MODIFY on them to other roles.
- **CREDIT_QUOTA:** credits per interval. The used count resets to 0 at each interval.
- **FREQUENCY:** DAILY, WEEKLY, MONTHLY, YEARLY, or NEVER.
  - **Default: starts immediately and resets monthly.**
  - Resets happen at **12:00 AM UTC**.
  - FREQUENCY and START_TIMESTAMP must be set together.
  - An optional END_TIMESTAMP suspends the warehouses at that time.
- **Triggers** (`ON n PERCENT DO ...`):
  - **NOTIFY**: alert only.
  - **SUSPEND**: suspends after running statements **finish**.
  - **SUSPEND_IMMEDIATE**: suspends now and **cancels** running statements.
  - Limits: **one SUSPEND, one SUSPEND_IMMEDIATE, and up to 5 NOTIFY** triggers. Thresholds can be **above 100%**.
- **Levels:**
  - **Account monitor:** only **one** per account, covers all warehouses.
  - **Warehouse monitors:** unlimited in number, up to **500 warehouses per monitor**. Each warehouse can belong to **only one** warehouse-level monitor.
  - An account monitor does not override warehouse-level assignments. Both apply.
- **Coverage:**
  - Warehouse credits **and** associated cloud services count toward the quota, *without* the 10% adjustment.
  - Resource monitors **can't suspend cloud services**.
  - ⚠️ **They don't control serverless features (Snowpipe, auto-clustering, MVs, serverless tasks) or AI services. Use budgets for those.**
- Once suspended, warehouses stay suspended until one of these happens:
  - the next interval starts;
  - the quota or threshold is raised;
  - the warehouse is removed from the monitor;
  - the monitor is dropped.
- Notifications are **off by default**. Admins must enable them. Non-admin users can receive emails for **warehouse** monitors (up to 5 users, with verified emails).
- Best practice: set the suspend threshold below 100% (for example 90%), because suspension isn't instantaneous.

**Exam traps**
- Resource monitors don't cover serverless compute. That's what budgets are for.
- SUSPEND lets running queries finish. SUSPEND_IMMEDIATE cancels them.
- A warehouse can't be assigned to two warehouse monitors.

**SQL example**
```sql
USE ROLE ACCOUNTADMIN;
CREATE RESOURCE MONITOR rm_etl WITH CREDIT_QUOTA = 500
  FREQUENCY = MONTHLY START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 75 PERCENT DO NOTIFY
           ON 90 PERCENT DO SUSPEND
           ON 100 PERCENT DO SUSPEND_IMMEDIATE;
ALTER WAREHOUSE etl_wh SET RESOURCE_MONITOR = rm_etl;
```

**Docs:** https://docs.snowflake.com/en/user-guide/resource-monitors

---

### 2.3 Monitoring — Cost and warehouse monitoring

**Core idea:** Total cost is **compute + storage + data transfer**. You monitor it in Snowsight (**Admin » Cost management**) or by querying `ACCOUNT_USAGE` / `ORGANIZATION_USAGE` views. **Budgets** complement resource monitors: they cover serverless features and send alerts when monthly spend is projected to exceed the limit.

**Key facts**
- Cost components:
  - **Compute:** warehouses, serverless features, cloud services, compute pools.
  - **Storage:** flat rate per TB, based on the **average daily** on-disk bytes over the month.
  - **Data transfer:** **ingress is free**. Egress is charged per TB and depends on region.
- **Budgets:** a monthly spending limit for the account or for custom groups of objects. They cover **serverless features**. Notifications go to email, cloud queues, or webhooks.
- Key views:
  - `METERING_HISTORY` (hourly, all compute types)
  - `METERING_DAILY_HISTORY` (daily; shows the cloud services adjustment)
  - `WAREHOUSE_METERING_HISTORY` (hourly per warehouse)
  - Per-feature views: `PIPE_USAGE_HISTORY`, `AUTOMATIC_CLUSTERING_HISTORY`, `SERVERLESS_TASK_HISTORY`
  - `USAGE_IN_CURRENCY_DAILY` (org level)
- Warehouse controls: auto-suspend and auto-resume are **on by default**, `STATEMENT_TIMEOUT_IN_SECONDS`, and the max cluster count.

**SQL example**
```sql
SELECT warehouse_name, SUM(credits_used) AS credits_30d
FROM snowflake.account_usage.warehouse_metering_history
WHERE start_time >= DATEADD(day, -30, CURRENT_TIMESTAMP())
  AND warehouse_id > 0
GROUP BY warehouse_name
ORDER BY credits_30d DESC
LIMIT 20;
```

**Docs:** https://docs.snowflake.com/en/user-guide/cost-understanding-overall · https://docs.snowflake.com/en/user-guide/cost-controlling · https://docs.snowflake.com/en/user-guide/cost-exploring-compute

---

### 2.3 Monitoring — Calculating virtual warehouse credit usage

**Core idea:** A running warehouse uses credits at a rate set by its size, and the rate **doubles with each size step**. Billing is **per second**, with a **60-second minimum** each time the warehouse starts or resumes. Multi-cluster warehouses multiply that rate by the number of running clusters. Cloud services are only billed above **10% of daily warehouse usage**.

**Credits per hour (standard Gen1 warehouses)**

| XS | S | M | L | XL | 2XL | 3XL | 4XL | 5XL | 6XL |
|---|---|---|---|---|---|---|---|---|---|
| 1 | 2 | 4 | 8 | 16 | 32 | 64 | 128 | 256 | 512 |

(Gen2 rates are listed in the Snowflake Service Consumption Table.)

**Key facts**
- **Per-second billing, 60 s minimum** on every start or resume.
  - Example: a warehouse runs 30 s, suspends, and resumes for 30 s. That bills 60 s + 60 s.
  - Example: a run of 61 s bills 61 s.
- **Resizing up** bills 1 minute for the **extra** resources only.
- Default size for `CREATE WAREHOUSE` and for Snowsight is **X-Small**.
- **Multi-cluster** (Enterprise+): credits = size rate × number of running clusters.
  - Example: Medium with 3 clusters running for 1 hour = **12 credits**.
  - Example: 3XL with 1 cluster for 1 h, then 2 clusters for 1 h = 64 + 128 = **192 credits**.
- Multi-cluster modes:
  - **Maximized:** min = max, all clusters start together.
  - **Auto-scale:** min < max.
- Scaling policies (auto-scale only):
  - **Standard** (default): favors avoiding queueing.
  - **Economy**: only adds a cluster if there's at least **6 minutes** of work for it.
- Max clusters depends on size: up to **300** for XS–M, down to **10** for 4XL–6XL. Snowsight caps the setting at 10.
- **Cloud services adjustment:**
  - Billed cloud services = cloud services − min(cloud services, **10% of warehouse credits**).
  - Calculated **per UTC day**. Serverless credits don't count toward the 10% base.
  - Example: 100 warehouse credits + 20 cloud services credits → adjustment of −10 → **110 billed**.
  - Example: 100 warehouse credits + 8 cloud services credits → **100 billed**.
- **Serverless features** (Snowpipe, auto-clustering, search optimization, MV maintenance, serverless tasks and alerts, ...):
  - Snowflake-managed compute, billed per second, rounded up to the second.
  - **No 60 s minimum** is mentioned for these.
  - Not controlled by resource monitors.

**Exam traps**
- The 60 s minimum applies **on every resume**, not once per day.
- ⚠️ **Cloud services count toward resource monitor quotas without the 10% adjustment, but on the bill they get the adjustment.**
- A larger warehouse doesn't always make small queries faster. Larger is for complex queries; **multi-cluster** is for concurrency.

**Docs:** https://docs.snowflake.com/en/user-guide/warehouses-overview · https://docs.snowflake.com/en/user-guide/cost-understanding-compute · https://docs.snowflake.com/en/user-guide/warehouses-multicluster

---

### 2.3 Monitoring — ACCOUNT_USAGE vs INFORMATION_SCHEMA

**Core idea:**
- **`SNOWFLAKE.ACCOUNT_USAGE`** is the account-wide, historical view of metadata and usage. It keeps **1 year** of history and **includes dropped objects**, but data arrives with a **latency of 45 minutes to 3 hours**.
- **`INFORMATION_SCHEMA`** exists in every database. It has **no latency** and shorter retention (7 days to 6 months), and it does not include dropped objects.

| | ACCOUNT_USAGE | INFORMATION_SCHEMA |
|---|---|---|
| Location | `SNOWFLAKE.ACCOUNT_USAGE` (shared SNOWFLAKE db) | `<db>.INFORMATION_SCHEMA` in every database |
| Dropped objects | **Included** | **Not included** |
| Latency | **45 min – 3 h**, depending on view | **None** (real time) |
| Retention | **1 year (365 days)** | **7 days – 6 months**, depending on function |
| Scope | Whole account | That database + account-level objects; only what your role can see |

- Typical ACCOUNT_USAGE latencies:
  - `QUERY_HISTORY`: 45 min
  - `LOGIN_HISTORY`: 2 h
  - `WAREHOUSE_METERING_HISTORY`: 3 h
- INFORMATION_SCHEMA table function retention:
  - `QUERY_HISTORY` and `LOGIN_HISTORY`: **7 days**
  - `COPY_HISTORY`: **14 days**
  - `WAREHOUSE_METERING_HISTORY`: **6 months**
- INFORMATION_SCHEMA rules:
  - It is read-only and can't be dropped.
  - Querying it needs a running warehouse.
  - Filters that aren't selective enough return an error.
- Access to ACCOUNT_USAGE:
  - ACCOUNTADMIN grants **`IMPORTED PRIVILEGES` on the SNOWFLAKE database** for full access.
  - For finer access, grant **SNOWFLAKE database roles**: `OBJECT_VIEWER`, `USAGE_VIEWER`, `USAGE_ADMIN`, `GOVERNANCE_VIEWER`, `SECURITY_VIEWER`.
- Related schemas:
  - **READER_ACCOUNT_USAGE**: usage of your reader accounts. Some views have 24 h latency.
  - **ORGANIZATION_USAGE**: org-wide usage and cost.

**Exam traps**
- "Need data from last week's dropped table" or "need 6+ months of query history" → **ACCOUNT_USAGE**.
- "Need results from a query that ran 1 minute ago" → **INFORMATION_SCHEMA**.
- Using database roles on the SNOWFLAKE database is **finer-grained** than IMPORTED PRIVILEGES.

**SQL example**
```sql
GRANT DATABASE ROLE SNOWFLAKE.USAGE_VIEWER TO ROLE finops;
SELECT user_name, COUNT(*) AS failed_logins
FROM snowflake.account_usage.login_history
WHERE is_success = 'NO'
  AND event_timestamp >= DATEADD(day, -7, CURRENT_TIMESTAMP())
GROUP BY user_name
LIMIT 50;
```

**Docs:** https://docs.snowflake.com/en/sql-reference/account-usage · https://docs.snowflake.com/en/sql-reference/info-schema

---

## Quick-review cheat sheet

1. **Role hierarchy:** ACCOUNTADMIN → (SECURITYADMIN → USERADMIN) and (SYSADMIN → custom roles); PUBLIC is granted to everyone. SECURITYADMIN = **MANAGE GRANTS**. USERADMIN = CREATE USER/ROLE. GLOBALORGADMIN (org account) is replacing ORGADMIN.
2. **ACCOUNTADMIN:** at least **2 users**, MFA required, never a default role, not a superuser. Custom roles must roll up to **SYSADMIN**.
3. **Managed access schema:** only the schema owner or a role with MANAGE GRANTS can grant. **Database roles** can't be activated with USE ROLE.
4. **Secondary roles:** `DEFAULT_SECONDARY_ROLES` defaults to `('ALL')`. Only the **primary** role authorizes CREATE.
5. **Network policies:** precedence is security integration > user > account. **Blocked beats allowed.** Inbound only. Need SECURITYADMIN+ to create and activate.
6. **Auth:** key-pair ≥ **2048-bit RSA**, two key slots for rotation. OAuth access token **10 min** default. ACCOUNTADMIN, SECURITYADMIN, ORGADMIN, and GLOBALORGADMIN are blocked by default in OAuth. Snowflake is the **SP**, the IdP authenticates.
7. **Account identifier:** `orgname-accountname` (hyphen in URLs, period in SQL). The locator is legacy and can't be changed.
8. **Enterprise+:** masking, row access, tag-based masking, aggregation/projection/differential privacy, access history and lineage, periodic rekeying, multi-cluster, 90-day Time Travel.
9. **Business Critical+:** Tri-Secret Secure, PrivateLink, failover/failback, Client Redirect, HIPAA/PCI.
10. **Policy order:** the row access policy is evaluated **before** masking. A **direct** masking policy beats a **tag-based** one. A tag holds one policy per data type. Max **50 tags** per object.
11. **Encryption:** 4-level key hierarchy (root → account → table → file). Keys rotate after **30 days**. Rekeying applies to retired keys older than **1 year** (Enterprise).
12. **Resource monitors:** only **ACCOUNTADMIN** creates them. Default: monthly, starts immediately. Triggers: 1 SUSPEND, 1 SUSPEND_IMMEDIATE, up to **5 NOTIFY**. One account-level monitor. A warehouse belongs to only **one** warehouse monitor. **No serverless coverage**; use budgets for that.
13. **Warehouse credits:** XS = 1 credit/hr, doubling per size (6XL = 512). **Per-second billing with a 60 s minimum per resume.** Multi-cluster = rate × running clusters.
14. **Cloud services:** billed only above **10% of daily warehouse credits** (per UTC day). 100 WH + 20 CS → 110 billed.
15. **ACCOUNT_USAGE vs INFORMATION_SCHEMA:**
    - ACCOUNT_USAGE: 1-year retention, includes dropped objects, **45 min – 3 h latency**.
    - INFORMATION_SCHEMA: no latency, 7 days – 6 months retention, no dropped objects.
16. **Alerts** start **suspended** (RESUME them) and need **EXECUTE ALERT**. Email notifications only go to **verified** users of the account, with up to 50 allowed recipients.
17. **Trust Center:** Security Essentials scanner is always on and free. CIS Benchmarks and Threat Intelligence are opt-in and billed as serverless.
