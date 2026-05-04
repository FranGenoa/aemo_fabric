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

# # Executive Briefing Generator — Agentic Pipeline
# 
# This notebook runs a **multi-agent pipeline** that queries the star schema (`gold.*` MLVs) built from your PostgreSQL data, aggregates portfolio intelligence, and uses **GPT-5.4** to generate a structured executive briefing.
# 
# ## Pipeline Flow
# 
# ```
# ┌─────────────────┐     ┌─────────────────────┐     ┌──────────────────┐     ┌────────────────┐
# │ Data Collector   │ ──▶ │ Risk Analyst Agent   │ ──▶ │ Obligation Agent │ ──▶ │ Briefing Agent │
# │ (Spark queries) │     │ (GPT-5.4)           │     │ (GPT-5.4)        │     │ (GPT-5.4)      │
# └─────────────────┘     └─────────────────────┘     └──────────────────┘     └────────────────┘
#                                                                                       │
#                                                                               ┌───────▼───────┐
#                                                                               │ Delta Table    │
#                                                                               │ + Display      │
#                                                                               └───────────────┘
# ```
# 
# ## Output
# - `dbo.executive_briefings` Delta table (one row per briefing run)
# - Printable executive narrative suitable for email/Power BI embedding
# 
# ## Prerequisites
# - Star schema MLVs created (run `build_star_schema_mlv.ipynb` first)
# - GPT-5.4 deployed on `cog-f33ruqnoxniha`
# - Your identity has **Cognitive Services OpenAI User** role


# CELL ********************

# Cell 1: Install dependencies
%pip install openai azure-identity --quiet

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 2: Configuration
import json
from datetime import datetime, date

# Azure OpenAI (GPT-5.4 on AI Foundry)
AZURE_OPENAI_ENDPOINT = "https://cog-f33ruqnoxniha.cognitiveservices.azure.com/"
DEPLOYMENT_NAME = "gpt-5.4"
API_VERSION = "2024-12-01-preview"

# Star schema references
GOLD_SCHEMA = "gold"
SRC_SCHEMA = "dbo"

# Briefing config
BRIEFING_LOOKBACK_DAYS = 7   # "this week" window
BRIEFING_FORWARD_DAYS = 30   # upcoming obligations/dates window

print(f"Endpoint: {AZURE_OPENAI_ENDPOINT}")
print(f"Model: {DEPLOYMENT_NAME}")
print(f"Briefing window: last {BRIEFING_LOOKBACK_DAYS}d → next {BRIEFING_FORWARD_DAYS}d")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ATTENTION: AI-generated code can include errors or operations you didn't intend. Review the code in this cell carefully before running it.

from azure.identity import DefaultAzureCredential

# Scope for Azure OpenAI / Cognitive Services
scope = "https://cognitiveservices.azure.com/.default"

credential = DefaultAzureCredential()

try:
    token = credential.get_token(scope).token
    print(f"Azure token acquired (first 30 chars): {token[:30]}...")
except Exception as e:
    raise RuntimeError(
        "Failed to acquire Azure AD token for Azure OpenAI. "
        "Ensure the notebook is running with a managed identity or another "
        "identity source supported by DefaultAzureCredential."
    ) from e

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 3: Initialize Azure OpenAI client with flexible auth (API key or Entra ID)
import os
from azure.identity import DefaultAzureCredential, get_bearer_token_provider
from openai import AzureOpenAI

# Prefer API key auth if available (avoids DefaultAzureCredential configuration issues)
# Set AZURE_OPENAI_API_KEY in your Fabric environment or notebook session if you want to use this path.
api_key = os.getenv("AZURE_OPENAI_API_KEY")

if api_key:
    # --- API key–based auth ---
    client = AzureOpenAI(
        azure_endpoint=AZURE_OPENAI_ENDPOINT,
        api_key=api_key,
        api_version=API_VERSION,
        timeout=120.0,
    )
else:
    # --- Entra ID (AAD) auth via DefaultAzureCredential ---
    # This requires a properly configured identity (Managed Identity, Azure CLI login, etc.).
    credential = DefaultAzureCredential()
    token_provider = get_bearer_token_provider(
        credential, "https://cognitiveservices.azure.com/.default"
    )

    client = AzureOpenAI(
        azure_endpoint=AZURE_OPENAI_ENDPOINT,
        azure_ad_token_provider=token_provider,
        api_version=API_VERSION,
        timeout=120.0,
    )

# Quick connectivity test with clear error handling
try:
    test = client.chat.completions.create(
        model=DEPLOYMENT_NAME,
        messages=[{"role": "user", "content": "Say 'connected' in one word."}],
        max_tokens=5,
    )
    print(f"GPT-5.4 connection: {test.choices[0].message.content}")
except Exception as e:
    raise RuntimeError(
        "Failed to connect to Azure OpenAI. "
        "If using API key auth, ensure AZURE_OPENAI_API_KEY is set. "
        "If using Entra ID, ensure DefaultAzureCredential has at least one valid identity "
        "(Managed Identity, Azure CLI login, etc.)."
    ) from e


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 4: Data Collector — query star schema for briefing context
from pyspark.sql import functions as F

# 4a. Portfolio overview
portfolio_df = spark.sql(f"""
    SELECT
        COUNT(*)                                          AS total_contracts,
        SUM(CASE WHEN risk_tier = 'critical' THEN 1 ELSE 0 END) AS critical_tier_count,
        SUM(CASE WHEN risk_tier = 'high' THEN 1 ELSE 0 END)     AS high_tier_count,
        ROUND(AVG(overall_risk_score), 2)                 AS avg_risk_score,
        ROUND(SUM(total_value), 2)                        AS total_portfolio_value,
        SUM(risk_count)                                   AS total_risks,
        SUM(open_risk_count)                              AS total_open_risks,
        SUM(obligation_count)                             AS total_obligations,
        SUM(overdue_obligation_count)                     AS total_overdue
    FROM {GOLD_SCHEMA}.fact_contracts
""")
portfolio = portfolio_df.collect()[0].asDict()

# 4b. Top risks (open, high/critical severity)
top_risks_df = spark.sql(f"""
    SELECT
        fr.title,
        fr.severity,
        fr.risk_category,
        dca.title AS contract_title,
        dca.contract_type,
        dp.name AS party_name
    FROM {GOLD_SCHEMA}.fact_risk_items fr
    JOIN {GOLD_SCHEMA}.dim_contract_attributes dca ON dca.contract_key = fr.contract_key
    LEFT JOIN {GOLD_SCHEMA}.bridge_contract_party bcp ON bcp.contract_key = fr.contract_key AND bcp.role = 'counterparty'
    LEFT JOIN {GOLD_SCHEMA}.dim_party dp ON dp.party_key = bcp.party_key
    WHERE fr.is_resolved = FALSE
      AND fr.severity IN ('critical', 'high')
    ORDER BY fr.severity_score DESC
    LIMIT 10
""")
top_risks = [row.asDict() for row in top_risks_df.collect()]

# 4c. Upcoming obligations (next N days)
upcoming_obligations_df = spark.sql(f"""
    SELECT
        fo.obligation_type,
        fo.due_date_key,
        fo.days_to_due,
        fo.status,
        dca.title AS contract_title,
        dca.contract_type,
        dp.name AS responsible_party
    FROM {GOLD_SCHEMA}.fact_obligations fo
    JOIN {GOLD_SCHEMA}.dim_contract_attributes dca ON dca.contract_key = fo.contract_key
    LEFT JOIN {GOLD_SCHEMA}.dim_party dp ON dp.party_key = fo.party_key
    WHERE fo.days_to_due BETWEEN 0 AND {BRIEFING_FORWARD_DAYS}
      AND fo.status NOT IN ('completed', 'waived')
    ORDER BY fo.days_to_due ASC
    LIMIT 15
""")
upcoming_obligations = [row.asDict() for row in upcoming_obligations_df.collect()]

# 4d. Expiring contracts (next 30 days)
expiring_df = spark.sql(f"""
    SELECT
        fc.contract_key,
        dca.title,
        dca.contract_type,
        dca.risk_tier,
        fc.expiry_date_key,
        DATEDIFF(fc.expiry_date_key, CURRENT_DATE) AS days_to_expiry,
        fc.total_value,
        fc.currency
    FROM {GOLD_SCHEMA}.fact_contracts fc
    JOIN {GOLD_SCHEMA}.dim_contract_attributes dca ON dca.contract_key = fc.contract_key
    WHERE fc.expiry_date_key IS NOT NULL
      AND DATEDIFF(fc.expiry_date_key, CURRENT_DATE) BETWEEN 0 AND {BRIEFING_FORWARD_DAYS}
    ORDER BY fc.expiry_date_key ASC
    LIMIT 10
""")
expiring_contracts = [row.asDict() for row in expiring_df.collect()]

# 4e. Risk trend (new risks this week)
new_risks_df = spark.sql(f"""
    SELECT severity, COUNT(*) AS count
    FROM {GOLD_SCHEMA}.fact_risk_items
    WHERE created_date_key >= DATE_SUB(CURRENT_DATE, {BRIEFING_LOOKBACK_DAYS})
    GROUP BY severity
    ORDER BY CASE severity WHEN 'critical' THEN 1 WHEN 'high' THEN 2 WHEN 'medium' THEN 3 ELSE 4 END
""")
new_risks_this_week = [row.asDict() for row in new_risks_df.collect()]

print(f"Portfolio: {portfolio['total_contracts']} contracts, ${portfolio['total_portfolio_value']:,.0f} total value")
print(f"Open risks: {portfolio['total_open_risks']} | Overdue obligations: {portfolio['total_overdue']}")
print(f"Top risks fetched: {len(top_risks)} | Upcoming obligations: {len(upcoming_obligations)}")
print(f"Expiring soon: {len(expiring_contracts)} | New risks this week: {sum(r['count'] for r in new_risks_this_week)}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 5: Agent helper + Agent definitions

def call_agent(system_prompt: str, user_content: str, max_tokens: int = 4000) -> dict:
    """Call GPT-5.4 with a system prompt and structured data, return parsed JSON."""
    response = client.chat.completions.create(
        model=DEPLOYMENT_NAME,
        messages=[
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_content},
        ],
        temperature=0.2,
        max_tokens=max_tokens,
        response_format={"type": "json_object"},
    )
    content = response.choices[0].message.content
    try:
        return json.loads(content)
    except json.JSONDecodeError:
        return {"error": "Failed to parse JSON", "raw": content[:1000]}


# ── Agent 1: Risk Analyst ──────────────────────────────────────
RISK_ANALYST_PROMPT = """You are a Risk Analyst Agent for a contract portfolio management platform.

Given portfolio risk data, produce a JSON analysis with:
- "risk_summary": str (2-3 sentences summarizing the risk posture)
- "critical_items": [{"title": str, "contract": str, "party": str, "recommendation": str}] (top 5 items needing immediate attention)
- "trend_assessment": str (1-2 sentences on whether risk is improving/worsening this week)
- "risk_score_interpretation": str (what the avg risk score means in business terms)

Be specific, actionable, and reference actual contract/party names from the data. Return JSON only."""

# ── Agent 2: Obligation Monitor ────────────────────────────────
OBLIGATION_MONITOR_PROMPT = """You are an Obligation Monitoring Agent for a contract management platform.

Given upcoming obligations and expiring contracts, produce a JSON analysis with:
- "urgent_actions": [{"action": str, "deadline": str, "contract": str, "party": str, "priority": "critical"|"high"|"medium"}] (top 5 most urgent)
- "expiry_alerts": [{"contract": str, "expiry_date": str, "value": str, "recommendation": str}] (contracts needing renewal decisions)
- "workload_forecast": str (1-2 sentences on team capacity needed over next 30 days)

Prioritize by business impact and deadline proximity. Return JSON only."""

# ── Agent 3: Executive Briefing Writer ─────────────────────────
BRIEFING_WRITER_PROMPT = """You are an Executive Briefing Writer creating a weekly contract portfolio intelligence report for C-level executives.

Given the risk analysis, obligation analysis, and portfolio metrics, produce a JSON briefing with:
- "headline": str (single impactful headline for this week, max 15 words)
- "executive_summary": str (3-4 sentence overview — state of the portfolio, key changes, top concern)
- "key_metrics": [{"metric": str, "value": str, "trend": "up"|"down"|"stable", "interpretation": str}] (5-7 KPIs)
- "immediate_actions": [{"action": str, "owner": str, "deadline": str, "rationale": str}] (top 3 actions for the exec team)
- "risk_narrative": str (2-3 paragraph narrative on risk landscape)
- "forward_look": str (1-2 paragraphs — what's coming in next 30 days, what to prepare for)
- "recommendations": [str] (3-5 strategic recommendations)

Tone: authoritative, concise, data-driven. Reference specific numbers and contract names. No filler language. Return JSON only."""

print("Agents defined: Risk Analyst, Obligation Monitor, Briefing Writer")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 6: Run Agent 1 — Risk Analyst
import time

print("▶ Running Risk Analyst Agent...")
t0 = time.time()

risk_input = json.dumps({
    "portfolio_overview": portfolio,
    "top_open_risks": top_risks,
    "new_risks_this_week": new_risks_this_week,
}, indent=2, default=str)

risk_analysis = call_agent(RISK_ANALYST_PROMPT, risk_input)

print(f"  Done in {time.time() - t0:.1f}s")
print(f"  Risk summary: {risk_analysis.get('risk_summary', 'N/A')[:200]}...")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 7: Run Agent 2 — Obligation Monitor
print("▶ Running Obligation Monitor Agent...")
t0 = time.time()

obligation_input = json.dumps({
    "upcoming_obligations": upcoming_obligations,
    "expiring_contracts": expiring_contracts,
    "total_overdue": portfolio["total_overdue"],
    "briefing_forward_days": BRIEFING_FORWARD_DAYS,
}, indent=2, default=str)

obligation_analysis = call_agent(OBLIGATION_MONITOR_PROMPT, obligation_input)

print(f"  Done in {time.time() - t0:.1f}s")
print(f"  Urgent actions: {len(obligation_analysis.get('urgent_actions', []))}")
print(f"  Expiry alerts: {len(obligation_analysis.get('expiry_alerts', []))}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 8: Run Agent 3 — Executive Briefing Writer (fan-in from agents 1 & 2)
print("▶ Running Executive Briefing Writer Agent...")
t0 = time.time()

briefing_input = json.dumps({
    "date": str(date.today()),
    "portfolio_metrics": portfolio,
    "risk_analysis": risk_analysis,
    "obligation_analysis": obligation_analysis,
    "new_risks_this_week": new_risks_this_week,
    "expiring_contracts_count": len(expiring_contracts),
}, indent=2, default=str)

briefing = call_agent(BRIEFING_WRITER_PROMPT, briefing_input, max_tokens=6000)

print(f"  Done in {time.time() - t0:.1f}s")
print(f"\n{'='*60}")
print(f"  HEADLINE: {briefing.get('headline', 'N/A')}")
print(f"{'='*60}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 9: Display the executive briefing
from IPython.display import display, Markdown

briefing_md = f"""
# 📊 Weekly Executive Briefing — {date.today().strftime('%d %B %Y')}

## {briefing.get('headline', 'Portfolio Update')}

### Executive Summary
{briefing.get('executive_summary', 'N/A')}

---

### Key Metrics
| Metric | Value | Trend | Interpretation |
|--------|-------|-------|----------------|
"""

for m in briefing.get("key_metrics", []):
    trend_icon = {"up": "📈", "down": "📉", "stable": "➡️"}.get(m.get("trend", ""), "")
    briefing_md += f"| {m.get('metric','')} | {m.get('value','')} | {trend_icon} {m.get('trend','')} | {m.get('interpretation','')} |\n"

briefing_md += f"""
---

### 🚨 Immediate Actions Required
"""
for i, action in enumerate(briefing.get("immediate_actions", []), 1):
    briefing_md += f"\n**{i}. {action.get('action', '')}**\n"
    briefing_md += f"   - Owner: {action.get('owner', 'TBD')} | Deadline: {action.get('deadline', 'ASAP')}\n"
    briefing_md += f"   - Rationale: {action.get('rationale', '')}\n"

briefing_md += f"""
---

### Risk Narrative
{briefing.get('risk_narrative', 'N/A')}

---

### Forward Look (Next 30 Days)
{briefing.get('forward_look', 'N/A')}

---

### Strategic Recommendations
"""
for rec in briefing.get("recommendations", []):
    briefing_md += f"- {rec}\n"

briefing_md += f"\n---\n*Generated by AI Portfolio Intelligence Agent | Model: {DEPLOYMENT_NAME} | {datetime.utcnow().strftime('%Y-%m-%d %H:%M UTC')}*"

display(Markdown(briefing_md))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Cell 10: Persist briefing to Delta table for historical tracking / Power BI
from pyspark.sql.types import StructType, StructField, StringType, FloatType, IntegerType

briefing_record = {
    "briefing_date": str(date.today()),
    "headline": briefing.get("headline"),
    "executive_summary": briefing.get("executive_summary"),
    "risk_narrative": briefing.get("risk_narrative"),
    "forward_look": briefing.get("forward_look"),
    "key_metrics_json": json.dumps(briefing.get("key_metrics", [])),
    "immediate_actions_json": json.dumps(briefing.get("immediate_actions", [])),
    "recommendations_json": json.dumps(briefing.get("recommendations", [])),
    "risk_analysis_json": json.dumps(risk_analysis),
    "obligation_analysis_json": json.dumps(obligation_analysis),
    # Portfolio snapshot
    "total_contracts": int(portfolio["total_contracts"]),
    "total_portfolio_value": float(portfolio["total_portfolio_value"] or 0),
    "avg_risk_score": float(portfolio["avg_risk_score"] or 0),
    "total_open_risks": int(portfolio["total_open_risks"]),
    "total_overdue_obligations": int(portfolio["total_overdue"]),
    "expiring_contracts_30d": len(expiring_contracts),
    # Metadata
    "model_deployment": DEPLOYMENT_NAME,
    "generated_at": datetime.utcnow().isoformat(),
}

df_briefing = spark.createDataFrame([briefing_record])

# Append mode — keeps history of all briefings over time
df_briefing.write.format("delta") \
    .mode("append") \
    .option("mergeSchema", "true") \
    .saveAsTable("dbo.executive_briefings")

print(f"✓ Briefing persisted to dbo.executive_briefings ({date.today()})")
print(f"  Total historical briefings: {spark.table('dbo.executive_briefings').count()}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
