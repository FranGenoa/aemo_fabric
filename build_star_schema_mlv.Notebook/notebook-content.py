# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "52494db2-443c-46d6-9026-1f4bb961cdbd",
# META       "default_lakehouse_name": "Doc_Intelligence_App_LH",
# META       "default_lakehouse_workspace_id": "78e7f171-c569-429c-b144-f15e07bae531",
# META       "known_lakehouses": [
# META         {
# META           "id": "52494db2-443c-46d6-9026-1f4bb961cdbd"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # Build a Star Schema with Materialized Lake Views
# 
# This notebook builds a **star schema** (fact + dimension tables) on top of the `docanalysis_*` Delta tables you ingested from Azure PostgreSQL into the Fabric Lakehouse `Doc_Intelligence_App_LH`.
# 
# It uses [**Materialized Lake Views (MLVs)**](https://learn.microsoft.com/en-us/fabric/data-engineering/materialized-lake-views/overview-materialized-lake-view) so Fabric handles refresh, dependency ordering, and data-quality constraints declaratively.
# 
# ## Source PostgreSQL relationships (recap)
# 
# ```
# documents 1───* contracts 1───* clauses
#                   │
#                   ├──* risk_items     (clause_id ↗)
#                   ├──* obligations    (clause_id, party_id ↗)
#                   ├──* key_dates
#                   ├──* contract_parties *──1 parties
#                   └──* document_chunks  (clause_id ↗)
# ```
# 
# ## Target star schema
# 
# **Facts** (grain → key measures)
# 
# | Fact | Grain | Measures |
# |---|---|---|
# | `fact_contracts` | 1 row / contract | `total_value`, `overall_risk_score`, `risk_count`, `obligation_count`, `clause_count`, `chunk_count` |
# | `fact_risk_items` | 1 row / risk | `severity_score`, `is_resolved` |
# | `fact_obligations` | 1 row / obligation | `days_to_due`, `is_overdue` |
# | `fact_key_dates` | 1 row / key date | `days_until` |
# 
# **Dimensions**
# 
# | Dim | Source | Notes |
# |---|---|---|
# | `dim_document` | `docanalysis_documents` | document attributes |
# | `dim_party` | `docanalysis_parties` | party attributes |
# | `dim_clause` | `docanalysis_clauses` | clause attributes |
# | `dim_contract_attributes` | `docanalysis_contracts` | type / risk_tier / governing law (descriptive only) |
# | `dim_date` | generated | one row per calendar day spanning all dates |
# | `bridge_contract_party` | `docanalysis_contract_parties` | many-to-many bridge with role |


# MARKDOWN ********************

# ## 0. Configuration
# 
# Set the source-table prefix and the schema where MLVs will be created. The default lakehouse is the one **attached to this notebook** — pin `Doc_Intelligence_App_LH` as the default before running.
# 
# Source tables (ingested from PostgreSQL) live in `dbo`; all star-schema MLVs are published to a new `gold` schema.

# CELL ********************

SRC_PREFIX = "docanalysis_"   # source Delta tables created by ingest notebook
SRC_SCHEMA = "dbo"            # schema where the ingested PostgreSQL tables live
MLV_SCHEMA = "gold"           # target schema for the star-schema MLVs

# Create the gold schema if it doesn't yet exist
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {MLV_SCHEMA}")

def src(table: str) -> str:
    """Fully qualified name of a source Delta table in the default lakehouse."""
    return f"{SRC_SCHEMA}.{SRC_PREFIX}{table}"

# Sanity check — list source tables we expect to see
expected = [
    "documents", "parties", "contracts", "contract_parties",
    "clauses", "risk_items", "obligations", "key_dates",
    "party_relationships", "document_chunks", "contract_versions",
]
existing = {r.tableName for r in spark.sql(f"SHOW TABLES IN {SRC_SCHEMA}").collect()}
for t in expected:
    name = f"{SRC_PREFIX}{t}"
    print(f"{'OK ' if name in existing else 'MISSING'}  {SRC_SCHEMA}.{name}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 1. Dimensions
# 
# Each dimension is a thin, deduplicated projection of a source table. We use `OR REPLACE` so re-running the notebook is idempotent.

# MARKDOWN ********************

# ### 1.1 `dim_document`

# CELL ********************

spark.sql(f"""
CREATE OR REPLACE MATERIALIZED LAKE VIEW {MLV_SCHEMA}.dim_document
(
    CONSTRAINT pk_doc CHECK (document_key IS NOT NULL) ON MISMATCH DROP
)
COMMENT "Document dimension — one row per uploaded document"
AS
SELECT
    id              AS document_key,
    filename,
    content_type,
    file_size_bytes,
    page_count,
    language,
    upload_status,
    owner_id,
    CAST(uploaded_at  AS DATE) AS uploaded_date,
    CAST(processed_at AS DATE) AS processed_date,
    uploaded_at,
    processed_at
FROM {src('documents')}
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 1.2 `dim_party`

# CELL ********************

spark.sql(f"""
CREATE OR REPLACE MATERIALIZED LAKE VIEW {MLV_SCHEMA}.dim_party
(
    CONSTRAINT pk_party CHECK (party_key IS NOT NULL) ON MISMATCH DROP,
    CONSTRAINT party_name_required CHECK (name IS NOT NULL) ON MISMATCH DROP
)
COMMENT "Party dimension — organisations / individuals / governments"
AS
SELECT
    id            AS party_key,
    name,
    party_type,
    jurisdiction,
    industry,
    abn_acn,
    created_at
FROM {src('parties')}
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 1.3 `dim_clause`

# CELL ********************

spark.sql(f"""
CREATE OR REPLACE MATERIALIZED LAKE VIEW {MLV_SCHEMA}.dim_clause
(
    CONSTRAINT pk_clause CHECK (clause_key IS NOT NULL) ON MISMATCH DROP
)
COMMENT "Clause dimension — extracted contract clauses"
AS
SELECT
    id              AS clause_key,
    contract_id,
    clause_type,
    clause_category,
    section_ref,
    page_number,
    confidence,
    LENGTH(original_text) AS clause_length_chars,
    created_at
FROM {src('clauses')}
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 1.4 `dim_contract_attributes`
# 
# Descriptive contract attributes (type, risk tier, governing law). Kept separate from `fact_contracts` so reports can slice on these without joining the fact's measures.

# CELL ********************

spark.sql(f"""
CREATE OR REPLACE MATERIALIZED LAKE VIEW {MLV_SCHEMA}.dim_contract_attributes
(
    CONSTRAINT pk_contract CHECK (contract_key IS NOT NULL) ON MISMATCH DROP
)
COMMENT "Contract descriptive attributes"
AS
SELECT
    id                       AS contract_key,
    contract_type,
    title,
    governing_law,
    governing_jurisdiction,
    currency,
    auto_renewal,
    renewal_notice_days,
    risk_tier,
    analysis_status,
    embedding_status
FROM {src('contracts')}
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 1.5 `bridge_contract_party`
# 
# The contract ↔ party relationship is many-to-many with a `role` attribute. A bridge keeps the star-schema joins clean.

# CELL ********************

spark.sql(f"""
CREATE OR REPLACE MATERIALIZED LAKE VIEW {MLV_SCHEMA}.bridge_contract_party
COMMENT "Many-to-many bridge between contracts and parties, with role"
AS
SELECT
    cp.contract_id  AS contract_key,
    cp.party_id     AS party_key,
    cp.role
FROM {src('contract_parties')} cp
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 1.6 `dim_date`
# 
# Generated calendar dimension covering every date that appears in source data (effective / expiry / due / uploaded). Built as an MLV from a CTE so refresh stays automatic.

# CELL ********************

spark.sql(f"""
CREATE OR REPLACE MATERIALIZED LAKE VIEW {MLV_SCHEMA}.dim_date
(
    CONSTRAINT pk_date CHECK (date_key IS NOT NULL) ON MISMATCH DROP
)
COMMENT "Calendar dimension generated from min/max dates across the model"
AS
WITH bounds AS (
    SELECT
        LEAST(
            COALESCE((SELECT MIN(effective_date) FROM {src('contracts')}),  CURRENT_DATE),
            COALESCE((SELECT MIN(CAST(uploaded_at AS DATE)) FROM {src('documents')}), CURRENT_DATE)
        ) AS d_min,
        GREATEST(
            COALESCE((SELECT MAX(expiry_date) FROM {src('contracts')}),       CURRENT_DATE),
            COALESCE((SELECT MAX(due_date)    FROM {src('obligations')}),     CURRENT_DATE),
            COALESCE((SELECT MAX(date_value)  FROM {src('key_dates')}),       CURRENT_DATE),
            DATE_ADD(CURRENT_DATE, 365)
        ) AS d_max
),
calendar AS (
    SELECT EXPLODE(SEQUENCE(d_min, d_max, INTERVAL 1 DAY)) AS d
    FROM bounds
)
SELECT
    d                              AS date_key,
    YEAR(d)                        AS year,
    QUARTER(d)                     AS quarter,
    MONTH(d)                       AS month,
    DATE_FORMAT(d, 'MMMM')         AS month_name,
    DAY(d)                         AS day,
    DAYOFWEEK(d)                   AS day_of_week,
    DATE_FORMAT(d, 'EEEE')         AS day_name,
    WEEKOFYEAR(d)                  AS iso_week,
    CASE WHEN DAYOFWEEK(d) IN (1,7) THEN TRUE ELSE FALSE END AS is_weekend
FROM calendar
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 2. Facts
# 
# Order matters logically (Fabric still resolves dependencies for you):
# 1. `fact_contracts` — central fact aggregating all child counts
# 2. `fact_risk_items`, `fact_obligations`, `fact_key_dates` — detail facts at finer grain

# MARKDOWN ********************

# ### 2.1 `fact_contracts` — one row per contract
# 
# Pre-aggregates child-table counts so the dashboard query is a single point lookup.

# CELL ********************

spark.sql(f"""
CREATE OR REPLACE MATERIALIZED LAKE VIEW {MLV_SCHEMA}.fact_contracts
(
    CONSTRAINT fk_doc      CHECK (document_key IS NOT NULL) ON MISMATCH DROP,
    CONSTRAINT valid_value CHECK (total_value IS NULL OR total_value >= 0) ON MISMATCH DROP
)
PARTITIONED BY (risk_tier)
COMMENT "Contract fact — one row per contract with pre-aggregated child counts"
AS
WITH risk_counts AS (
    SELECT contract_id,
           COUNT(*)                                       AS risk_count,
           SUM(CASE WHEN severity = 'critical' THEN 1 ELSE 0 END) AS critical_risk_count,
           SUM(CASE WHEN severity = 'high'     THEN 1 ELSE 0 END) AS high_risk_count,
           SUM(CASE WHEN is_resolved = FALSE   THEN 1 ELSE 0 END) AS open_risk_count
    FROM {src('risk_items')}
    GROUP BY contract_id
),
obl_counts AS (
    SELECT contract_id,
           COUNT(*)                                       AS obligation_count,
           SUM(CASE WHEN status = 'overdue' THEN 1 ELSE 0 END) AS overdue_obligation_count
    FROM {src('obligations')}
    GROUP BY contract_id
),
clause_counts AS (
    SELECT contract_id, COUNT(*) AS clause_count
    FROM {src('clauses')}
    GROUP BY contract_id
),
party_counts AS (
    SELECT contract_id, COUNT(DISTINCT party_id) AS party_count
    FROM {src('contract_parties')}
    GROUP BY contract_id
)
SELECT
    c.id                  AS contract_key,
    c.document_id         AS document_key,
    c.contract_type,
    c.risk_tier,
    c.effective_date      AS effective_date_key,
    c.expiry_date         AS expiry_date_key,
    c.total_value,
    c.currency,
    c.classification_confidence,
    c.overall_risk_score,
    c.chunk_count,
    COALESCE(rc.risk_count,             0) AS risk_count,
    COALESCE(rc.critical_risk_count,    0) AS critical_risk_count,
    COALESCE(rc.high_risk_count,        0) AS high_risk_count,
    COALESCE(rc.open_risk_count,        0) AS open_risk_count,
    COALESCE(oc.obligation_count,       0) AS obligation_count,
    COALESCE(oc.overdue_obligation_count,0) AS overdue_obligation_count,
    COALESCE(cc.clause_count,           0) AS clause_count,
    COALESCE(pc.party_count,            0) AS party_count,
    c.analysed_at,
    c.created_at
FROM {src('contracts')} c
LEFT JOIN risk_counts   rc ON rc.contract_id = c.id
LEFT JOIN obl_counts    oc ON oc.contract_id = c.id
LEFT JOIN clause_counts cc ON cc.contract_id = c.id
LEFT JOIN party_counts  pc ON pc.contract_id = c.id
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 2.2 `fact_risk_items` — one row per risk

# CELL ********************

spark.sql(f"""
CREATE OR REPLACE MATERIALIZED LAKE VIEW {MLV_SCHEMA}.fact_risk_items
(
    CONSTRAINT fk_contract CHECK (contract_key IS NOT NULL) ON MISMATCH DROP
)
PARTITIONED BY (severity)
COMMENT "Risk fact — one row per flagged risk item"
AS
SELECT
    id              AS risk_key,
    contract_id     AS contract_key,
    clause_id       AS clause_key,
    risk_category,
    severity,
    CASE severity
        WHEN 'low'      THEN 1
        WHEN 'medium'   THEN 2
        WHEN 'high'     THEN 3
        WHEN 'critical' THEN 4
        ELSE 0
    END             AS severity_score,
    title,
    regulation_ref,
    is_resolved,
    CAST(resolved_at AS DATE) AS resolved_date_key,
    CAST(created_at  AS DATE) AS created_date_key,
    created_at
FROM {src('risk_items')}
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 2.3 `fact_obligations` — one row per obligation

# CELL ********************

spark.sql(f"""
CREATE OR REPLACE MATERIALIZED LAKE VIEW {MLV_SCHEMA}.fact_obligations
(
    CONSTRAINT fk_contract CHECK (contract_key IS NOT NULL) ON MISMATCH DROP
)
PARTITIONED BY (status)
COMMENT "Obligation fact — one row per trackable commitment"
AS
SELECT
    id              AS obligation_key,
    contract_id     AS contract_key,
    clause_id       AS clause_key,
    party_id        AS party_key,
    obligation_type,
    status,
    frequency,
    due_date        AS due_date_key,
    DATEDIFF(due_date, CURRENT_DATE) AS days_to_due,
    CASE
        WHEN due_date IS NOT NULL
         AND due_date < CURRENT_DATE
         AND status NOT IN ('completed','waived') THEN TRUE
        ELSE FALSE
    END             AS is_overdue,
    CAST(created_at AS DATE) AS created_date_key,
    created_at
FROM {src('obligations')}
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ### 2.4 `fact_key_dates` — one row per key calendar event

# CELL ********************

spark.sql(f"""
CREATE OR REPLACE MATERIALIZED LAKE VIEW {MLV_SCHEMA}.fact_key_dates
(
    CONSTRAINT fk_contract CHECK (contract_key IS NOT NULL) ON MISMATCH DROP,
    CONSTRAINT date_set    CHECK (date_value_key IS NOT NULL) ON MISMATCH DROP
)
PARTITIONED BY (date_type)
COMMENT "Key dates fact — one row per calendar event derived from a contract"
AS
SELECT
    id              AS key_date_key,
    contract_id     AS contract_key,
    date_type,
    date_value      AS date_value_key,
    DATEDIFF(date_value, CURRENT_DATE) AS days_until,
    alert_days_before,
    description,
    created_at
FROM {src('key_dates')}
""")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## 3. Verify the model
# 
# List all MLVs and run sample queries that exercise the star joins.

# CELL ********************

spark.sql(f"SHOW MATERIALIZED LAKE VIEWS IN {MLV_SCHEMA}").show(50, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Top-10 highest-risk contracts with party + document context
spark.sql(f"""
SELECT
    fc.contract_key,
    dca.contract_type,
    dca.risk_tier,
    dd.filename,
    fc.total_value,
    fc.overall_risk_score,
    fc.critical_risk_count,
    fc.open_risk_count,
    fc.overdue_obligation_count
FROM {MLV_SCHEMA}.fact_contracts        fc
JOIN {MLV_SCHEMA}.dim_contract_attributes dca ON dca.contract_key = fc.contract_key
JOIN {MLV_SCHEMA}.dim_document          dd  ON dd.document_key  = fc.document_key
ORDER BY fc.overall_risk_score DESC NULLS LAST, fc.critical_risk_count DESC
LIMIT 10
""").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Risk severity distribution by contract type
spark.sql(f"""
SELECT
    dca.contract_type,
    fr.severity,
    COUNT(*)                              AS risk_count,
    SUM(CASE WHEN fr.is_resolved THEN 0 ELSE 1 END) AS open_count
FROM {MLV_SCHEMA}.fact_risk_items        fr
JOIN {MLV_SCHEMA}.dim_contract_attributes dca ON dca.contract_key = fr.contract_key
GROUP BY dca.contract_type, fr.severity
ORDER BY dca.contract_type, fr.severity
""").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Upcoming obligations in the next 60 days, joined to the party responsible
spark.sql(f"""
SELECT
    fo.due_date_key,
    dp.name        AS party,
    fo.obligation_type,
    fo.status,
    fo.days_to_due,
    fc.contract_key,
    dca.contract_type
FROM {MLV_SCHEMA}.fact_obligations       fo
LEFT JOIN {MLV_SCHEMA}.dim_party         dp  ON dp.party_key      = fo.party_key
JOIN {MLV_SCHEMA}.fact_contracts         fc  ON fc.contract_key   = fo.contract_key
JOIN {MLV_SCHEMA}.dim_contract_attributes dca ON dca.contract_key = fo.contract_key
WHERE fo.days_to_due BETWEEN 0 AND 60
  AND fo.status NOT IN ('completed','waived')
ORDER BY fo.days_to_due
""").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Notes & next steps
# 
# * **Refresh** — Fabric refreshes MLVs automatically when source tables change (Change Data Feed). To force a rebuild, drop and recreate or use the lakehouse UI's *Refresh* action.
# * **Dependencies** — `fact_contracts` references `risk_items`, `obligations`, `clauses`, `contract_parties`. Fabric resolves the dependency graph for you, so order in this notebook is for readability only.
# * **Schema names** — MLV docs note that all-uppercase schema names aren't supported; we publish into the lowercase `gold` schema and read sources from `dbo`.
# * **Power BI** — once these MLVs land, point a Direct Lake semantic model at `fact_contracts` + the dims for instant dashboards.
# * **Re-run safety** — every cell uses `CREATE OR REPLACE MATERIALIZED LAKE VIEW`, so re-running rebuilds in place.
# * **Limitations to know**: no UDFs, no DML, no time-travel queries inside the MLV definition, no temp views as sources.
