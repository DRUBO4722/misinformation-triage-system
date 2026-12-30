import os
import requests
import streamlit as st

API_BASE_URL = os.getenv("TRIAGE_API_URL", "http://127.0.0.1:8000")

st.set_page_config(
    page_title="Misinformation & Crisis Triage Dashboard",
    page_icon="🚨",
    layout="wide",
)

st.title("🚨 Real-Time Misinformation & Crisis Triage Dashboard")
st.caption("Live monitoring backed by Redpanda, PostgreSQL, Qdrant RAG, Burst Analytics, and FastAPI.")

with st.sidebar:
    st.header("Controls")
    api_url = st.text_input("FastAPI Base URL", value=API_BASE_URL)
    window_minutes = st.slider("Burst Detection Window (minutes)", min_value=15, max_value=1440, value=1440, step=15)
    alert_limit = st.slider("Max Alerts to Display", min_value=1, max_value=50, value=10)
    if st.button("Refresh Now"):
        st.rerun()


def fetch_json(path: str, params: dict | None = None) -> tuple[dict | None, str | None]:
    try:
        resp = requests.get(f"{api_url.rstrip('/')}{path}", params=params, timeout=5)
        resp.raise_for_status()
        return resp.json(), None
    except Exception as exc:
        return None, str(exc)


health_data, health_err = fetch_json("/health")
summary_data, summary_err = fetch_json("/summary", params={"window_minutes": window_minutes})
alerts_data, alerts_err = fetch_json("/alerts", params={"limit": alert_limit})

if health_err:
    st.error(f"FastAPI unreachable at `{api_url}`: {health_err}")
    st.info("Start the API first in another terminal: `uvicorn src.api.main:app --host 127.0.0.1 --port 8000 --reload`")
    st.stop()

st.success(f"API Status: `{health_data.get('status', 'ok')}` ({health_data.get('service', 'misinformation-triage-api')})")

if summary_err:
    st.error(f"Failed to load `/summary`: {summary_err}")
else:
    col1, col2, col3 = st.columns(3)
    col1.metric("Total Social Events", summary_data.get("total_events", 0))
    col2.metric("Total Assessments", summary_data.get("total_assessments", 0))
    high_crit_count = sum(
        item.get("count", 0)
        for item in summary_data.get("status_breakdown", [])
        if item.get("status") in ("HIGH", "CRITICAL")
    )
    col3.metric("Active HIGH / CRITICAL Events", high_crit_count)

    st.subheader("Latest Triage Status Breakdown")
    breakdown = summary_data.get("status_breakdown", [])
    if breakdown:
        st.dataframe(breakdown, use_container_width=True)
    else:
        st.info("No triage assessments available yet.")

    st.subheader(f"Platform Burst Analytics ({window_minutes}m)")
    bursts = summary_data.get("platform_bursts", [])
    if bursts:
        st.dataframe(bursts, use_container_width=True)
    else:
        st.info("No platform activity in the selected window.")

st.subheader("Latest HIGH & CRITICAL Alerts")
if alerts_err:
    st.error(f"Failed to load `/alerts`: {alerts_err}")
else:
    alerts = alerts_data.get("alerts", []) if alerts_data else []
    if alerts:
        for alert in alerts:
            badge = "🔴 CRITICAL" if alert.get("triage_status") == "CRITICAL" else "🟠 HIGH"
            with st.expander(
                f"{badge} | {alert.get('event_id')} ({alert.get('source_platform')}) — Risk: {alert.get('risk_score'):.4f}"
            ):
                st.write(f"**Summary:** {alert.get('claim_summary')}")
                st.write(f"**Model Version:** `{alert.get('model_version')}` | **Assessed At:** `{alert.get('assessed_at')}`")
    else:
        st.info("No HIGH or CRITICAL alerts found.")


st.divider()
st.subheader("Quick Claim Tester (Semantic RAG)")
st.caption("Test any claim against Qdrant fact_check_claims embeddings without altering live streaming metrics.")
claim_input = st.text_area(
    "Enter a claim or crisis post to check similarity",
    placeholder="Example: Authorities shutting down customer savings accounts immediately",
    height=80,
)
if st.button("Check Claim Similarity"):
    if not claim_input.strip():
        st.warning("Please enter a claim first.")
    else:
        try:
            import os
            from qdrant_client import QdrantClient
            from sentence_transformers import SentenceTransformer

            qdrant_host = os.getenv("QDRANT_HOST", "qdrant")
            qdrant_port = int(os.getenv("QDRANT_PORT", "6333"))
            model_name = os.getenv("EMBEDDING_MODEL", "all-MiniLM-L6-v2")
            collection_name = os.getenv("QDRANT_COLLECTION", "fact_check_claims")

            @st.cache_resource
            def _load_rag_resources(m_name: str, q_host: str, q_port: int):
                return SentenceTransformer(m_name), QdrantClient(host=q_host, port=q_port)

            model, client = _load_rag_resources(model_name, qdrant_host, qdrant_port)
            vec = model.encode(claim_input.strip()).tolist()

            if not client.collection_exists(collection_name=collection_name):
                st.info(f"Collection '{collection_name}' not found yet.")
            else:
                if hasattr(client, "query_points"):
                    res = client.query_points(collection_name=collection_name, query=vec, limit=3)
                    hits = getattr(res, "points", res)
                else:
                    hits = client.search(collection_name=collection_name, query_vector=vec, limit=3)

                if not hits:
                    st.info("No matching fact-check claims found.")
                else:
                    for idx, hit in enumerate(hits, start=1):
                        score = getattr(hit, "score", 0.0)
                        payload = getattr(hit, "payload", {}) or {}
                        st.markdown(f"**Match #{idx}** — Similarity Score: `{score:.4f}`")
                        st.json(payload)
        except Exception as exc:
            st.error(f"Could not run claim check: {exc}")
