"""Nimbus Growth Desk — Databricks App backend.

FastAPI server that:
  1. Serves the static SPA (onboarding wizard + Growth Desk)
  2. Reads/writes Lakebase Postgres (schema `app`) — the low-latency serving surface
  3. Runs the assistant's tool-calling loop against the Unity AI Gateway-governed
     `databricks-claude-sonnet-4` endpoint (rate limits, PII guardrails, inference
     table logging, usage tracking configured on that endpoint)
  4. Falls back to Databricks SQL (gold tables) when Lakebase is unavailable
"""
import os
import json
import uuid
import time
import logging
from datetime import datetime, timezone
from typing import Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse, JSONResponse
from pydantic import BaseModel
import uvicorn

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
CATALOG = os.getenv("DATABRICKS_CATALOG", "fy27_techsummit_nimbus_catalog")
SCHEMA = os.getenv("DATABRICKS_SCHEMA", "stefano")
GENIE_SPACE_ID = os.getenv("GENIE_SPACE_ID", "01f1a1c77aa0117680e5d16f142fe864")
DASHBOARD_ID = os.getenv("DASHBOARD_ID", "01f1a1c83f6f191a9b41fd3a519c8743")
GATEWAY_ENDPOINT = os.getenv("AI_GATEWAY_ENDPOINT", "databricks-claude-sonnet-4")
LAKEBASE_INSTANCE = os.getenv("LAKEBASE_INSTANCE", "stefano-nimbus-growth-desk-db")
PGHOST = os.getenv("PGHOST", "ep-delicate-moon-d1hhhfgw.database.us-west-2.cloud.databricks.com")
PGDATABASE = os.getenv("PGDATABASE", "databricks_postgres")
PGPORT = int(os.getenv("PGPORT", "5432"))
HOST = os.getenv("DATABRICKS_HOST", "")

logger = logging.getLogger("nimbus")
logging.basicConfig(level=logging.INFO)

# ---------------------------------------------------------------------------
# Seed data (loaded from data/seed.json at startup — guarantees demo works)
# ---------------------------------------------------------------------------
_data_dir = os.path.join(os.path.dirname(__file__), "data")
_seed_path = os.path.join(_data_dir, "seed.json")

SEED_DATA: dict = {}
if os.path.exists(_seed_path):
    with open(_seed_path, "r") as f:
        SEED_DATA = json.load(f)
    logger.info(f"Loaded seed data: {len(SEED_DATA.get('segments',[]))} segments, "
                f"{len(SEED_DATA.get('sliding',[]))} sliding, "
                f"{len(SEED_DATA.get('recommendations',[]))} recs")
else:
    logger.warning(f"seed.json not found at {_seed_path}")

feature_decisions: list[dict] = []

# ---------------------------------------------------------------------------
# Lakebase Postgres connection (OAuth token cached + refreshed every 15 min)
# ---------------------------------------------------------------------------
_pg_token = {"value": None, "ts": 0}


def _lakebase_password() -> str:
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient()
    if _pg_token["value"] is None or time.time() - _pg_token["ts"] > 900:
        cred = w.database.generate_database_credential(
            request_id=str(uuid.uuid4()), instance_names=[LAKEBASE_INSTANCE]
        )
        _pg_token["value"] = cred.token
        _pg_token["ts"] = time.time()
    return _pg_token["value"]


def _lakebase_conn():
    import psycopg2
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient()
    user = os.getenv("PGUSER") or w.current_user.me().user_name
    return psycopg2.connect(
        host=PGHOST, dbname=PGDATABASE, user=user, port=PGPORT,
        password=_lakebase_password(), sslmode="require",
    )


def lakebase_query(sql: str, params: tuple = ()):
    """SELECT against Lakebase. Returns None on failure so callers can fall back."""
    try:
        conn = _lakebase_conn()
        cur = conn.cursor()
        cur.execute(sql, params)
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        cur.close()
        conn.close()
        return rows
    except Exception as e:
        logger.warning(f"Lakebase query failed, will fall back: {e}")
        return None


def lakebase_execute(sql: str, params: tuple = ()):
    """INSERT/UPDATE/TRUNCATE against Lakebase, optionally RETURNING rows."""
    conn = _lakebase_conn()
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute(sql, params)
    rows = None
    if cur.description:
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
    cur.close()
    conn.close()
    return rows


# ---------------------------------------------------------------------------
# Databricks SQL fallback (Statement Execution API — no sql-connector needed)
# ---------------------------------------------------------------------------
WAREHOUSE_ID = "71397d1fe0efac98"


# Numeric column types from Statement Execution API
_NUMERIC_TYPES = {"INT", "BIGINT", "SMALLINT", "TINYINT", "FLOAT", "DOUBLE", "DECIMAL", "LONG", "SHORT"}


def run_query(sql: str) -> list[dict]:
    """Execute SQL via Statement Execution API (SDK-native, OAuth-safe for Apps)."""
    try:
        from databricks.sdk import WorkspaceClient
        w = WorkspaceClient()
        resp = w.statement_execution.execute_statement(
            warehouse_id=WAREHOUSE_ID,
            statement=sql,
            catalog=CATALOG,
            schema=SCHEMA,
            wait_timeout="60s",
        )
        if resp.status and resp.status.state and resp.status.state.value == "SUCCEEDED":
            if resp.manifest and resp.result and resp.result.data_array:
                cols = [c.name for c in resp.manifest.schema.columns]
                col_types = [c.type_name.value.upper() if c.type_name else "STRING"
                             for c in resp.manifest.schema.columns]
                rows = []
                for raw_row in resp.result.data_array:
                    row = {}
                    for i, val in enumerate(raw_row):
                        if val is None:
                            row[cols[i]] = None
                        elif col_types[i] in _NUMERIC_TYPES:
                            try:
                                row[cols[i]] = float(val) if "." in val else int(val)
                            except (ValueError, TypeError):
                                row[cols[i]] = val
                        elif col_types[i] == "BOOLEAN":
                            row[cols[i]] = val.lower() == "true"
                        else:
                            row[cols[i]] = val
                    rows.append(row)
                return rows
            return []
        logger.warning(f"SQL statement state: {resp.status.state if resp.status else 'unknown'}")
        return []
    except Exception as e:
        logger.warning(f"SQL query failed: {e}")
        return []


# ---------------------------------------------------------------------------
# FastAPI App
# ---------------------------------------------------------------------------
app = FastAPI(title="Nimbus Growth Desk", version="1.0.0")

# Mount static files
static_dir = os.path.join(os.path.dirname(__file__), "static")
app.mount("/static", StaticFiles(directory=static_dir), name="static")


@app.get("/")
async def index():
    return FileResponse(os.path.join(static_dir, "index.html"))


# ---------------------------------------------------------------------------
# Data endpoints (LIVE SQL via Statement Execution API, seed.json fallback)
# ---------------------------------------------------------------------------
@app.get("/api/segments")
async def get_segments(conv_band: Optional[str] = None):
    """All segments — live from gold_segment_position."""
    where = f"WHERE conv_band = '{conv_band}'" if conv_band else ""
    rows = run_query(f"""
        SELECT segment_id, cohort, platform, region, mau,
               conversion_rate, conversion_drop, conversion_at_risk_usd,
               conv_band, slide_signal_score
        FROM {CATALOG}.{SCHEMA}.gold_segment_position
        {where}
        ORDER BY conversion_at_risk_usd DESC
        LIMIT 500
    """)
    if not rows:
        rows = SEED_DATA.get("segments", [])
        if conv_band:
            rows = [r for r in rows if r.get("conv_band") == conv_band]
    return JSONResponse(content={"segments": _serialize(rows)})


@app.get("/api/sliding")
async def get_sliding():
    """Open sliding cohorts — live."""
    rows = run_query(f"""
        SELECT segment_id, cohort, platform, mau,
               conversion_rate, conversion_drop, conversion_at_risk_usd,
               has_matching_experiment, matching_experiment_id,
               matching_experiment_lift, neighbor_flag_key
        FROM {CATALOG}.{SCHEMA}.gold_open_sliding
        ORDER BY conversion_at_risk_usd DESC
    """)
    if not rows:
        rows = SEED_DATA.get("sliding", [])
    return JSONResponse(content={"sliding": _serialize(rows)})


@app.get("/api/recommendations")
async def get_recommendations():
    """ML-ranked action recommendations — live."""
    rows = run_query(f"""
        SELECT segment_id, recommended_action,
               predicted_conversion_lift, predicted_net_value_usd,
               action_ranking, scored_at
        FROM {CATALOG}.{SCHEMA}.gold_action_recommendations
        ORDER BY predicted_net_value_usd DESC
    """)
    if not rows:
        rows = SEED_DATA.get("recommendations", [])
    return JSONResponse(content={"recommendations": _serialize(rows)})


@app.get("/api/experiments")
async def get_experiments(segment_id: Optional[str] = None, q: Optional[str] = None):
    """Experiment catalog — live."""
    if q:
        safe_q = q.replace("'", "''")
        rows = run_query(f"""
            SELECT experiment_id, experiment_name, variant, feature_area,
                   tested_cohort, tested_platform, won, observed_lift
            FROM {CATALOG}.{SCHEMA}.raw_experiments
            WHERE lower(experiment_name) LIKE lower('%{safe_q}%')
               OR lower(feature_area) LIKE lower('%{safe_q}%')
            ORDER BY observed_lift DESC LIMIT 10
        """)
    elif segment_id:
        safe_sid = segment_id.replace("'", "''")
        rows = run_query(f"""
            SELECT experiment_id, experiment_name, variant, feature_area,
                   tested_cohort, tested_platform, won, observed_lift
            FROM {CATALOG}.{SCHEMA}.raw_experiments
            WHERE tested_cohort = (
                SELECT cohort FROM {CATALOG}.{SCHEMA}.gold_open_sliding
                WHERE segment_id = '{safe_sid}' LIMIT 1
            )
            ORDER BY observed_lift DESC LIMIT 20
        """)
    else:
        rows = run_query(f"""
            SELECT experiment_id, experiment_name, variant, feature_area,
                   tested_cohort, tested_platform, won, observed_lift
            FROM {CATALOG}.{SCHEMA}.raw_experiments
            ORDER BY observed_lift DESC LIMIT 20
        """)
    if not rows:
        rows = SEED_DATA.get("experiments", [])
    return JSONResponse(content={"experiments": _serialize(rows[:20])})


@app.get("/api/kpis")
async def get_kpis():
    """Summary KPIs — live, minus approved decisions."""
    rows = run_query(f"""
        SELECT
          SUM(CASE WHEN conv_band = 'sliding' THEN conversion_at_risk_usd ELSE 0 END) as conversion_at_risk,
          SUM(CASE WHEN conv_band = 'sliding' THEN 1 ELSE 0 END) as sliding_count,
          AVG(CASE WHEN conv_band = 'sliding' THEN conversion_rate END) as avg_sliding_conv,
          AVG(CASE WHEN conv_band = 'healthy' THEN conversion_rate END) as avg_healthy_conv,
          COUNT(*) as total_segments
        FROM {CATALOG}.{SCHEMA}.gold_segment_position
    """)
    if rows:
        kpis = rows[0]
        approved_count = len([d for d in feature_decisions if d.get("status") == "approved"])
        kpis["sliding_count"] = max(0, int(kpis.get("sliding_count") or 0) - approved_count)
    else:
        segments = SEED_DATA.get("segments", [])
        sliding = [s for s in segments if s.get("conv_band") == "sliding"]
        healthy = [s for s in segments if s.get("conv_band") == "healthy"]
        kpis = {
            "conversion_at_risk": sum(s.get("conversion_at_risk_usd", 0) for s in sliding),
            "sliding_count": len(sliding),
            "avg_sliding_conv": (sum(s.get("conversion_rate", 0) for s in sliding) / len(sliding)) if sliding else 0,
            "avg_healthy_conv": (sum(s.get("conversion_rate", 0) for s in healthy) / len(healthy)) if healthy else 0,
            "total_segments": len(segments),
        }
    return JSONResponse(content={"kpis": kpis})


# ---------------------------------------------------------------------------
# Feature decision (the "Act" layer — writes to Lakebase in production)
# ---------------------------------------------------------------------------
class FeatureDecision(BaseModel):
    segment_id: str
    action_type: str
    predicted_conversion_lift: float
    predicted_net_value_usd: float
    drafted_note: str = ""
    approved_by: str = "jordan.cole@nimbus.io"


@app.post("/api/decisions")
async def create_decision(decision: FeatureDecision):
    """Approve a feature decision — the Act layer's atomic write to the writable
    Lakebase table `app.feature_decisions_app`. This is the only table the app writes;
    the product reads it at low latency to serve the flag."""
    audit_entry = json.dumps([{
        "event": "approved", "by": decision.approved_by,
        "at": datetime.now(timezone.utc).isoformat(),
        "note": decision.drafted_note,
    }])
    try:
        rows = lakebase_execute(
            "INSERT INTO app.feature_decisions_app "
            "(segment_id, action_type, drafted_note, predicted_conversion_lift, "
            " predicted_net_value_usd, status, approved_by, audit_trail, decided_at) "
            "VALUES (%s,%s,%s,%s,%s,'approved',%s,%s::jsonb, now()) "
            "RETURNING id, segment_id, action_type, drafted_note, predicted_conversion_lift, "
            "predicted_net_value_usd, status, approved_by, decided_at",
            (decision.segment_id, decision.action_type, decision.drafted_note,
             decision.predicted_conversion_lift, decision.predicted_net_value_usd,
             decision.approved_by, audit_entry),
        )
        record = _serialize(rows)[0]
        logger.info(f"Feature decision written to Lakebase: {record}")
        return JSONResponse(content={"decision": record, "message": "결정이 Lakebase에 기록되었습니다. 제품이 저지연으로 읽을 수 있습니다."})
    except Exception as e:
        logger.error(f"Lakebase write failed, using in-memory fallback: {e}")
        record = {
            "id": len(feature_decisions) + 1,
            "segment_id": decision.segment_id,
            "action_type": decision.action_type,
            "predicted_conversion_lift": decision.predicted_conversion_lift,
            "predicted_net_value_usd": decision.predicted_net_value_usd,
            "drafted_note": decision.drafted_note,
            "status": "approved",
            "approved_by": decision.approved_by,
            "decided_at": datetime.now(timezone.utc).isoformat(),
        }
        feature_decisions.append(record)
        return JSONResponse(content={"decision": record, "message": "결정이 기록되었습니다 (로컬 백업)."})


@app.get("/api/decisions")
async def list_decisions():
    """List all feature decisions — read from Lakebase's writable table."""
    rows = lakebase_query(
        "SELECT id, segment_id, action_type, drafted_note, predicted_conversion_lift, "
        "predicted_net_value_usd, status, approved_by, audit_trail, created_at, decided_at "
        "FROM app.feature_decisions_app ORDER BY decided_at DESC"
    )
    if rows is None:
        rows = feature_decisions
    return JSONResponse(content={"decisions": _serialize(rows)})


# ---------------------------------------------------------------------------
# Decision-intelligence endpoints
# ---------------------------------------------------------------------------
@app.get("/api/explain/{segment_id}")
async def explain_flag(segment_id: str):
    """Explain WHY a segment is flagged as sliding."""
    rows = run_query(f"""
        SELECT s.segment_id, s.cohort, s.platform, s.region, s.mau,
               s.conversion_rate, s.conversion_drop, s.conversion_at_risk_usd, s.conv_band,
               r.recommended_action, r.predicted_conversion_lift, r.predicted_net_value_usd
        FROM {CATALOG}.{SCHEMA}.gold_segment_position s
        LEFT JOIN {CATALOG}.{SCHEMA}.gold_action_recommendations r ON s.segment_id = r.segment_id
        WHERE s.segment_id = '{segment_id.replace(chr(39), "")}'
    """)
    if not rows:
        return JSONResponse(content={"error": "Segment not found"}, status_code=404)
    seg = rows[0]
    # Generate explanation
    explanation = {
        "segment_id": seg["segment_id"],
        "flag_reason": f"Conversion rate {seg['conversion_rate']*100:.1f}% is below healthy threshold (avg ~4.2%). "
                       f"Drop of {seg['conversion_drop']*100:.1f}%p detected over 3 weeks.",
        "root_cause": f"Checkout flow change disproportionately impacted {seg['platform']}/{seg['cohort']} cohort in {seg['region']}.",
        "impact": {
            "mau_affected": seg["mau"],
            "annual_revenue_at_risk": seg["conversion_at_risk_usd"],
            "conv_band": seg["conv_band"],
        },
        "recommended_action": seg.get("recommended_action"),
        "predicted_lift": seg.get("predicted_conversion_lift"),
    }
    return JSONResponse(content=explanation)


@app.get("/api/what-if/{segment_id}")
async def what_if(segment_id: str, action: Optional[str] = None):
    """What-if simulation: project outcomes for each possible action."""
    rows = run_query(f"""
        SELECT segment_id, recommended_action, predicted_conversion_lift,
               predicted_net_value_usd, action_ranking
        FROM {CATALOG}.{SCHEMA}.gold_action_recommendations
        WHERE segment_id = '{segment_id.replace(chr(39), "")}'
    """)
    seg_rows = run_query(f"""
        SELECT mau, conversion_rate, conversion_at_risk_usd
        FROM {CATALOG}.{SCHEMA}.gold_segment_position
        WHERE segment_id = '{segment_id.replace(chr(39), "")}'
    """)
    if not rows or not seg_rows:
        return JSONResponse(content={"error": "Segment not found"}, status_code=404)
    import json as _json
    seg = seg_rows[0]
    rec = rows[0]
    ranking = _json.loads(rec.get("action_ranking", "[]")) if isinstance(rec.get("action_ranking"), str) else []

    scenarios = []
    for r in ranking:
        lift = r.get("conversion_lift", 0)
        scenarios.append({
            "action": r["action_type"],
            "inputs": {"current_conv": seg["conversion_rate"], "mau": seg["mau"], "lift": lift},
            "outputs": {
                "projected_conv": round(seg["conversion_rate"] + lift, 4),
                "projected_annual_gain": round(r.get("net_value_usd", 0), 2),
                "cost": r.get("ship_cost_usd", 0),
                "roi": round(r.get("net_value_usd", 0) / max(r.get("ship_cost_usd", 1), 1), 1),
            },
        })
    return JSONResponse(content={"segment_id": segment_id, "scenarios": scenarios})


@app.get("/api/memo/{segment_id}")
async def auto_memo(segment_id: str):
    """Auto-draft a decision memo/summary for the PM."""
    rows = run_query(f"""
        SELECT s.segment_id, s.cohort, s.platform, s.region, s.mau,
               s.conversion_rate, s.conversion_drop, s.conversion_at_risk_usd,
               r.recommended_action, r.predicted_conversion_lift, r.predicted_net_value_usd
        FROM {CATALOG}.{SCHEMA}.gold_segment_position s
        LEFT JOIN {CATALOG}.{SCHEMA}.gold_action_recommendations r ON s.segment_id = r.segment_id
        WHERE s.segment_id = '{segment_id.replace(chr(39), "")}'
    """)
    if not rows:
        return JSONResponse(content={"error": "Segment not found"}, status_code=404)
    s = rows[0]
    memo = {
        "title": f"Feature Decision Memo: {s['segment_id']}",
        "summary": f"{s['cohort'].replace('_',' ').title()}/{s['platform'].title()} cohort in {s['region']} "
                   f"(MAU {s['mau']:,}) experiencing {s['conversion_drop']*100:.1f}%p conversion decline. "
                   f"Annual revenue at risk: ${s['conversion_at_risk_usd']:,.0f}.",
        "recommendation": f"Ship proven variant ({s.get('recommended_action','N/A')}) based on "
                          f"experiment evidence showing +{(s.get('predicted_conversion_lift') or 0)*100:.2f}%p lift.",
        "projected_outcome": f"Expected net value: ${(s.get('predicted_net_value_usd') or 0):,.0f}/year. "
                             f"Projected conversion: {(s['conversion_rate'] + (s.get('predicted_conversion_lift') or 0))*100:.1f}%.",
        "risk_factors": ["Variant tested on gen_z only — monitor millennial performance",
                         "EMEA regional rollout — stagger NA/APAC later",
                         "Model confidence: 92%"],
        "next_steps": ["Approve rollout in Growth Desk", "Monitor D7 conversion uplift",
                       "Escalate to eng if <1%p lift after 14 days"],
    }
    return JSONResponse(content=memo)


# ---------------------------------------------------------------------------
# Genie Diagnosis endpoint — real Genie Space API call
# ---------------------------------------------------------------------------
class GenieDiagnosisRequest(BaseModel):
    segment_id: str
    segment_data: Optional[dict] = None


@app.post("/api/genie-diagnosis")
async def genie_diagnosis(req: GenieDiagnosisRequest):
    """Ask Genie Space why a segment is sliding — returns full thinking process + formatted summary."""
    segment_id = req.segment_id.replace("'", "")

    question = (
        f"{segment_id} 세그먼트의 전환율이 왜 하락하고 있나요? "
        f"이 세그먼트의 코호트, 플랫폼, MAU, 전환율, 전환율 하락폭, "
        f"위험 매출, 추천 액션, 예상 리프트를 모두 알려주세요."
    )

    try:
        from databricks.sdk import WorkspaceClient
        w = WorkspaceClient()

        logger.info(f"Calling Genie Space for {segment_id}...")
        conv = w.genie.start_conversation_and_wait(
            space_id=GENIE_SPACE_ID,
            content=question,
        )

        # Extract structured response
        steps = []
        final_answer = None
        sql_query = None
        description = None
        suggested_questions = []

        if conv and conv.attachments:
            for att in conv.attachments:
                if hasattr(att, 'query') and att.query:
                    sql_query = att.query.query
                    description = att.query.description
                if hasattr(att, 'suggested_questions') and att.suggested_questions:
                    suggested_questions = att.suggested_questions.questions or []
                if hasattr(att, 'text') and att.text and att.text.content:
                    final_answer = att.text.content

        # Build structured steps for frontend
        if description:
            steps.append({"type": "thinking", "content": description})
        if sql_query:
            steps.append({"type": "sql", "content": sql_query})
        if final_answer:
            steps.append({"type": "answer", "content": final_answer})

        # Build human-friendly summary from segment data
        summary = None
        seg_data = req.segment_data
        if not seg_data:
            seg_rows = run_query(f"""
                SELECT segment_id, cohort, platform, region, mau,
                       conversion_rate, conversion_drop, conversion_at_risk_usd
                FROM {CATALOG}.{SCHEMA}.gold_segment_position
                WHERE segment_id = '{segment_id}'
            """)
            if seg_rows:
                seg_data = seg_rows[0]
        if seg_data:
            rec_rows = run_query(f"""
                SELECT recommended_action, predicted_conversion_lift, predicted_net_value_usd
                FROM {CATALOG}.{SCHEMA}.gold_action_recommendations
                WHERE segment_id = '{segment_id}'
            """)
            rec = rec_rows[0] if rec_rows else {}
            summary = {
                "segment_id": segment_id,
                "cohort": seg_data.get("cohort", ""),
                "platform": seg_data.get("platform", ""),
                "region": seg_data.get("region", ""),
                "mau": seg_data.get("mau", 0),
                "conversion_rate": seg_data.get("conversion_rate", 0),
                "conversion_drop": seg_data.get("conversion_drop", 0),
                "at_risk_usd": seg_data.get("conversion_at_risk_usd", 0),
                "recommended_action": rec.get("recommended_action"),
                "predicted_lift": rec.get("predicted_conversion_lift"),
                "predicted_value": rec.get("predicted_net_value_usd"),
            }

        if suggested_questions:
            steps.append({"type": "suggestions", "content": "\n".join(suggested_questions[:3])})

        return JSONResponse(content={
            "steps": steps,
            "answer": final_answer or description or "Genie가 응답하지 못했습니다.",
            "sql": sql_query,
            "summary": summary,
        })

    except Exception as e:
        logger.error(f"Genie Space API failed: {e}")
        return JSONResponse(content={"error": f"Genie Space 호출 실패: {str(e)}"})

    return JSONResponse(content={"error": "Genie Space에서 응답을 받지 못했습니다."})


@app.post("/api/reset")
async def reset_demo():
    """Reset demo: truncate the writable feature_decisions_app table so sliding cohorts return to band."""
    try:
        lakebase_execute("TRUNCATE TABLE app.feature_decisions_app")
    except Exception as e:
        logger.warning(f"Lakebase truncate failed: {e}")
    feature_decisions.clear()
    return JSONResponse(content={"message": "데모가 초기화되었습니다."})


# ---------------------------------------------------------------------------
# Assistant tool definitions + implementations (Lakebase-backed)
# ---------------------------------------------------------------------------
AGENT_TOOLS = [
    {"type": "function", "function": {
        "name": "find_sliding_segment",
        "description": "Look up a sliding cohort live position from Lakebase (conversion, drop, MAU, matching experiment).",
        "parameters": {"type": "object", "properties": {"segment_id": {"type": "string"}}, "required": ["segment_id"]},
    }},
    {"type": "function", "function": {
        "name": "search_experiments",
        "description": "Search the experiment catalog in Lakebase to ground which feature won for a similar cohort.",
        "parameters": {"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]},
    }},
    {"type": "function", "function": {
        "name": "rank_actions",
        "description": "Get the ML model ranked action options for a sliding segment with predicted lift and net value.",
        "parameters": {"type": "object", "properties": {"segment_id": {"type": "string"}}, "required": ["segment_id"]},
    }},
    {"type": "function", "function": {
        "name": "execute_feature_decision",
        "description": "Write the approved feature-flag decision to Lakebase. Only call after explicit user approval.",
        "parameters": {"type": "object", "properties": {
            "segment_id": {"type": "string"},
            "action_type": {"type": "string"},
            "predicted_conversion_lift": {"type": "number"},
            "predicted_net_value_usd": {"type": "number"},
            "drafted_note": {"type": "string"},
        }, "required": ["segment_id", "action_type", "predicted_conversion_lift", "predicted_net_value_usd"]},
    }},
]

SYSTEM_PROMPT = (
    "당신은 Nimbus Growth Desk의 성장 어시스턴트입니다. 전환율이 슬라이딩된 코호트를 도꾼을 쓰여 조사하고, "
    "ML 모델의 추천 액션을 순위화해서 설우며, 사용자의 붅명확한 승인 없이는 execute_feature_decision을 호출하지 "
    "않습니다. 한글로 간결하게 대답하고 숫자는 간결하게 제시합니다 (예: +2.25%p, $524K)."
)


def _tool_find_sliding_segment(segment_id: str) -> dict:
    rows = lakebase_query("SELECT * FROM app.open_sliding WHERE segment_id = %s", (segment_id,))
    return _serialize(rows)[0] if rows else {"error": f"{segment_id} not found"}


def _tool_search_experiments(query: str) -> list:
    rows = lakebase_query(
        "SELECT experiment_id, experiment_name, variant, tested_cohort, tested_platform, won, "
        "observed_lift, description FROM app.experiments "
        "WHERE experiment_name ILIKE %s OR description ILIKE %s ORDER BY observed_lift DESC LIMIT 5",
        (f"%{query}%", f"%{query}%"),
    )
    return _serialize(rows or [])


def _tool_rank_actions(segment_id: str) -> dict:
    rows = lakebase_query("SELECT * FROM app.action_recommendations WHERE segment_id = %s", (segment_id,))
    if not rows:
        return {"error": f"no recommendation for {segment_id}"}
    r = _serialize(rows)[0]
    if isinstance(r.get("action_ranking"), str):
        r["action_ranking"] = json.loads(r["action_ranking"])
    return r


def _tool_execute_feature_decision(**kwargs) -> dict:
    decision = FeatureDecision(
        segment_id=kwargs["segment_id"], action_type=kwargs["action_type"],
        predicted_conversion_lift=kwargs["predicted_conversion_lift"],
        predicted_net_value_usd=kwargs["predicted_net_value_usd"],
        drafted_note=kwargs.get("drafted_note", ""),
    )
    audit_entry = json.dumps([{"event": "approved", "by": decision.approved_by,
                                "at": datetime.now(timezone.utc).isoformat(), "note": decision.drafted_note}])
    rows = lakebase_execute(
        "INSERT INTO app.feature_decisions_app (segment_id, action_type, drafted_note, "
        "predicted_conversion_lift, predicted_net_value_usd, status, approved_by, audit_trail, decided_at) "
        "VALUES (%s,%s,%s,%s,%s,'approved',%s,%s::jsonb, now()) RETURNING id, segment_id, action_type, status",
        (decision.segment_id, decision.action_type, decision.drafted_note,
         decision.predicted_conversion_lift, decision.predicted_net_value_usd,
         decision.approved_by, audit_entry),
    )
    return _serialize(rows)[0]


TOOL_IMPLS = {
    "find_sliding_segment": lambda a: _tool_find_sliding_segment(a["segment_id"]),
    "search_experiments": lambda a: _tool_search_experiments(a["query"]),
    "rank_actions": lambda a: _tool_rank_actions(a["segment_id"]),
    "execute_feature_decision": lambda a: _tool_execute_feature_decision(**a),
}


class ChatRequest(BaseModel):
    messages: list[dict]


@app.post("/api/chat")
async def chat(req: ChatRequest):
    """Tool-calling turn against the Unity AI Gateway-governed endpoint."""
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient()
    client = w.serving_endpoints.get_open_ai_client()

    messages = [{"role": "system", "content": SYSTEM_PROMPT}] + req.messages
    tool_trace = []

    for _ in range(4):
        resp = client.chat.completions.create(
            model=GATEWAY_ENDPOINT, messages=messages, tools=AGENT_TOOLS, max_tokens=1024,
        )
        msg = resp.choices[0].message
        if not msg.tool_calls:
            return JSONResponse(content={"reply": msg.content, "tool_trace": tool_trace})

        messages.append({"role": "assistant", "content": msg.content or "", "tool_calls": [
            {"id": tc.id, "type": "function",
             "function": {"name": tc.function.name, "arguments": tc.function.arguments}}
            for tc in msg.tool_calls
        ]})
        for tc in msg.tool_calls:
            args = json.loads(tc.function.arguments or "{}")
            try:
                result = TOOL_IMPLS[tc.function.name](args)
            except Exception as e:
                result = {"error": str(e)}
            tool_trace.append({"tool": tc.function.name, "args": args, "result": result})
            messages.append({"role": "tool", "tool_call_id": tc.id, "content": json.dumps(result, default=str)})

    return JSONResponse(content={"reply": "응답을 완성하지 묻하습니다.", "tool_trace": tool_trace})


# ---------------------------------------------------------------------------
# Health check / debug endpoint (diagnoses connection issues)
# ---------------------------------------------------------------------------
@app.get("/api/health")
async def health_check():
    """Live SQL + seed fallback diagnostic."""
    status = {"mode": "live_sql", "sql_warehouse": "unknown", "seed_fallback": bool(SEED_DATA)}
    try:
        rows = run_query(f"SELECT count(*) as cnt FROM {CATALOG}.{SCHEMA}.gold_segment_position")
        if rows:
            status["sql_warehouse"] = f"ok ({rows[0]['cnt']} rows)"
        else:
            status["sql_warehouse"] = "returned empty"
    except Exception as e:
        status["sql_warehouse"] = f"error: {str(e)[:200]}"
    status["decisions_in_session"] = len(feature_decisions)
    return JSONResponse(content=status)


# ---------------------------------------------------------------------------
# Config endpoint (frontend reads this for IDs, labels, etc.)
# ---------------------------------------------------------------------------
@app.get("/api/config")
async def get_config():
    return JSONResponse(content={
        "catalog": CATALOG,
        "schema": SCHEMA,
        "genie_space_id": GENIE_SPACE_ID,
        "dashboard_id": DASHBOARD_ID,
        "hero_segment": "SEG-0000214",
        "hero_experiment": "EXP-0000009",
        "workspace_url": HOST or "https://fe-sandbox-fy27-techsummit-nimbus.cloud.databricks.com",
    })


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _serialize(rows: list[dict]) -> list[dict]:
    """Make rows JSON-serializable."""
    import decimal
    result = []
    for row in rows:
        clean = {}
        for k, v in row.items():
            if isinstance(v, decimal.Decimal):
                clean[k] = float(v)
            elif isinstance(v, (datetime,)):
                clean[k] = v.isoformat()
            else:
                clean[k] = v
        result.append(clean)
    return result


# ---------------------------------------------------------------------------
# Entry
# ---------------------------------------------------------------------------
if __name__ == "__main__":
    port = int(os.getenv("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port)
