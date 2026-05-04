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

# CELL ********************

PG_HOST = "psql-f33ruqnoxniha.postgres.database.azure.com"
PG_PORT = 5432
PG_DB   = "docanalysis"

# Your Entra UPN (the user added as a PostgreSQL principal). MUST match exactly.
PG_USER = "admin@MngEnvMCAP470378.onmicrosoft.com"  # <-- CHANGE ME

# Schema to ingest from
PG_SCHEMA = "public"

# Optional: restrict to specific tables (empty list = ALL user tables)
ONLY_TABLES = []  # e.g. ["documents", "contracts", "clauses"]

# Tables to skip entirely (e.g. very large or non-relational types)
SKIP_TABLES = []

# Lakehouse target — set to None to skip writing Delta tables
LAKEHOUSE_PREFIX = "docanalysis_"   # e.g. table 'documents' becomes 'docanalysis_documents'
WRITE_TO_LAKEHOUSE = True
WRITE_MODE = "overwrite"            # 'overwrite' or 'append'

# JDBC tuning
FETCH_SIZE = 1000
JDBC_DRIVER = "org.postgresql.Driver"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

AZURE_CLI_CLIENT_ID = "04b07795-8ddb-461a-bbee-02f9e1bf7b46"  # Microsoft public client (Azure CLI)
ENTRA_TENANT_ID = "adfafe5c-959d-4200-b697-3a7fe24753e9"     # your tenant
PG_TOKEN_RESOURCE = "https://ossrdbms-aad.database.windows.net"
PG_TOKEN_SCOPE = f"{PG_TOKEN_RESOURCE}/.default"


def get_pg_access_token() -> str:
    """Return an Entra access token for Azure PostgreSQL.

    In Fabric notebooks, use mssparkutils.credentials.getToken when available.
    If it's not available (e.g., running locally), fall back to DefaultAzureCredential.
    On failure, raise a clear error instead of a long chained stack trace.
    """
    # Try Fabric runtime first
    try:
        from notebookutils import mssparkutils  # type: ignore
        token = mssparkutils.credentials.getToken(
            "https://ossrdbms-aad.database.windows.net"
        )
        if token:
            return token
    except Exception:
        # If we're not in Fabric or mssparkutils isn't available, fall back below
        pass

    # Fallback for local Spark / VS Code using DefaultAzureCredential
    try:
        from azure.identity import DefaultAzureCredential

        return DefaultAzureCredential().get_token(
            "https://ossrdbms-aad.database.windows.net/.default"
        ).token
    except Exception as e:
        # Provide a concise, actionable error message
        raise RuntimeError(
            "Failed to acquire Entra access token for Azure PostgreSQL. "
            "If you are in Fabric, ensure the notebook is running with a Fabric runtime that "
            "supports mssparkutils.credentials.getToken, or configure local Azure credentials "
            "(Environment, Managed Identity, Azure CLI, etc.) when running outside Fabric."
        ) from e


access_token = get_pg_access_token()
print(f"Token acquired (len={len(access_token)})")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}?sslmode=require"

def jdbc_props(token: str) -> dict:
    return {
        "user": PG_USER,
        "password": token,
        "driver": JDBC_DRIVER,
        "sslmode": "require",
        "fetchsize": str(FETCH_SIZE),
    }

def read_query(query: str, token: str | None = None):
    """Read an arbitrary SQL query as a Spark DataFrame."""
    token = token or get_pg_access_token()
    return (
        spark.read.format("jdbc")
        .option("url", JDBC_URL)
        .option("dbtable", f"({query}) AS q")
        .options(**jdbc_props(token))
        .load()
    )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

discovery_sql = f"""
SELECT table_schema, table_name
FROM information_schema.tables
WHERE table_schema = '{PG_SCHEMA}'
  AND table_type = 'BASE TABLE'
ORDER BY table_name
"""

tables_df = read_query(discovery_sql, access_token)
tables_df.show(50, truncate=False)

all_tables = [r["table_name"] for r in tables_df.collect()]
print(f"Found {len(all_tables)} tables in schema '{PG_SCHEMA}'")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Types that JDBC can't translate cleanly — cast to text
UNSUPPORTED_TYPES = {"USER-DEFINED", "vector", "tsvector", "box", "line", "polygon", "path", "circle"}

columns_sql = f"""
SELECT table_name, column_name, data_type, udt_name
FROM information_schema.columns
WHERE table_schema = '{PG_SCHEMA}'
ORDER BY table_name, ordinal_position
"""

cols_df = read_query(columns_sql, access_token)
cols_pd = cols_df.toPandas()

def select_list_for(table: str) -> str:
    """Build a SELECT column list, casting unsupported types to text."""
    rows = cols_pd[cols_pd["table_name"] == table]
    parts = []
    for _, r in rows.iterrows():
        col = f'"{r["column_name"]}"'
        if r["data_type"] in UNSUPPORTED_TYPES or r["udt_name"] in UNSUPPORTED_TYPES:
            parts.append(f'{col}::text AS "{r["column_name"]}"')
        else:
            parts.append(col)
    return ", ".join(parts) if parts else "*"

# Quick preview
for t in all_tables[:5]:
    print(f"{t}: {select_list_for(t)[:120]}...")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import DataFrame

# Determine which tables to load
targets = ONLY_TABLES if ONLY_TABLES else all_tables
targets = [t for t in targets if t not in SKIP_TABLES]

# Refresh token before bulk load
access_token = get_pg_access_token()

loaded: dict[str, DataFrame] = {}
errors: dict[str, str] = {}

for tbl in targets:
    cols = select_list_for(tbl)
    query = f'SELECT {cols} FROM "{PG_SCHEMA}"."{tbl}"'
    try:
        df = read_query(query, access_token)
        df.createOrReplaceTempView(tbl)
        loaded[tbl] = df
        print(f"loaded  {tbl:30s}  cols={len(df.columns):3d}")
    except Exception as e:
        errors[tbl] = str(e)[:200]
        print(f"FAILED  {tbl:30s}  {e}")

print(f"\nLoaded: {len(loaded)} / {len(targets)} tables")
if errors:
    print(f"Errors: {list(errors.keys())}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import DataFrame

# Write all loaded tables into the specified Lakehouse (Doc_Intelligence_App_LH), dbo schema
LAKEHOUSE_BASE_PATH = "abfss://AMA_Fabric_Workspace@onelake.dfs.fabric.microsoft.com/Doc_Intelligence_App_LH.Lakehouse/Tables"
LAKEHOUSE_NAME = "Doc_Intelligence_App_LH"
LAKEHOUSE_SCHEMA = "dbo"

if WRITE_TO_LAKEHOUSE:
    for tbl, df in loaded.items():
        target_name = f"{LAKEHOUSE_PREFIX}{tbl}"  # logical table name
        table_full_name = f"{LAKEHOUSE_NAME}.{LAKEHOUSE_SCHEMA}.{target_name}"
        table_path = f"{LAKEHOUSE_BASE_PATH}/{LAKEHOUSE_SCHEMA}/{target_name}"

        try:
            (
                df.write
                .format("delta")
                .mode(WRITE_MODE)
                .option("path", table_path)
                .saveAsTable(table_full_name)
            )
            print(f"wrote   {table_full_name}  ({df.count():,} rows)  ->  {table_path}")
        except Exception as e:
            print(f"FAILED  {table_full_name}: {e}")
else:
    print("Lakehouse write skipped (WRITE_TO_LAKEHOUSE=False)")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import Row

summary = [Row(table=t, rows=df.count(), columns=len(df.columns)) for t, df in loaded.items()]
spark.createDataFrame(summary).orderBy("table").show(50, truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Example join: contracts with their document filenames and risk counts
spark.sql("""
SELECT
    c.id              AS contract_id,
    c.contract_type,
    c.risk_tier,
    d.filename,
    COUNT(r.id)       AS risk_count
FROM contracts c
LEFT JOIN documents  d ON d.id = c.document_id
LEFT JOIN risk_items r ON r.contract_id = c.id
GROUP BY c.id, c.contract_type, c.risk_tier, d.filename
ORDER BY risk_count DESC
LIMIT 20
""").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pprint import pprint

# Get default Lakehouse name from the current notebook context
ctx = notebookutils.runtime.context
default_lh_name = ctx['defaultLakehouseName']

print(f"Default Lakehouse: {default_lh_name}")

# In a schemas-enabled Lakehouse, the Spark catalog exposes tables under:
#   <lakehouse_name>.<schema_name>.<table_name>
# For most Fabric lakehouses the default schema is "dbo".

schema_name = "dbo"  # adjust if you use a different schema

# Build the fully qualified database (catalog.schema) for SHOW TABLES
# This avoids the SCHEMA_NOT_FOUND error you saw before.
db_qualified = f"{default_lh_name}.{schema_name}"

# Retrieve tables from the Spark catalog
# NOTE: In this Spark build, SHOW TABLES returns columns: namespace, tableName, isTemporary
# (not 'database'). We use those actual column names to avoid KeyErrors.

tables_df = spark.sql(f"SHOW TABLES IN {db_qualified}")

print("Schema of SHOW TABLES result:")
print(tables_df.printSchema())

tables = tables_df.collect()
print(f"\nFound {len(tables)} tables in database '{db_qualified}':\n")

for row in tables:
    # row has: namespace (database), tableName, isTemporary
    pprint({
        "namespace": row["namespace"],
        "tableName": row["tableName"],
        "isTemporary": row["isTemporary"],
    })


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
