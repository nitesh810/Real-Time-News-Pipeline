import functions_framework
import base64
import json
import logging
import datetime
from dateutil.parser import parse as date_parse
from google.cloud import bigquery

BQ = bigquery.Client()

RAW_TABLE = "iot-realtime-streaming.news_data.news_raw"
FINAL_TABLE = "iot-realtime-streaming.news_data.news_sentiments"


def _parse_pubdate(value):
    """Safely parse any datetime format."""
    if not value:
        return None
    try:
        return date_parse(value)
    except:
        return None


@functions_framework.cloud_event
def news_final(cloud_event):
    message = cloud_event.data.get("message", {})
    data_bytes = message.get("data")
    attributes = message.get("attributes", {}) or {}
    msg_id = message.get("messageId") or attributes.get("messageId")

    if not data_bytes:
        logging.error("No data field in Pub/Sub message")
        return

    # Decode & parse JSON
    raw_json = base64.b64decode(data_bytes).decode("utf-8")
    try:
        article = json.loads(raw_json)
    except Exception:
        logging.exception("Invalid JSON received")
        article = {}

    ingest_time = datetime.datetime.utcnow()

    # ------------------ RAW TABLE INSERT (Bronze Layer) ------------------
    raw_row = {
        "raw_payload": article,  # Use JSON column type
        "published_at": _parse_pubdate(article.get("pubDate") or article.get("publishedAt")),
        "source": article.get("source_id") or (article.get("source") or {}).get("name"),
        "ingest_time": ingest_time.isoformat(),
        "message_id": msg_id
    }

    err1 = BQ.insert_rows_json(RAW_TABLE, [raw_row])
    if err1:
        logging.error("ERROR writing raw row: %s", err1)
    else:
        logging.info("Raw row saved")


    # ------------------ FINAL TABLE (Silver Layer) ------------------
    title = article.get("title", "")
    desc = article.get("description", "")
    pub_raw = article.get("pubDate") or article.get("publishedAt")
    published_at = _parse_pubdate(pub_raw)
    source = article.get("source_id") or (article.get("source") or {}).get("name", "")

    # Sentiment scoring
    text = (title + " " + desc).lower()
    score = 0.0
    if any(x in text for x in ["good", "win", "growth", "up", "rise"]):
        score = 1.0
    elif any(x in text for x in ["bad", "loss", "down", "fall", "drop"]):
        score = -1.0

    final_row = {
        "title": title,
        "description": desc,
        "published_at": published_at.isoformat() if published_at else None,
        "source": source,
        "sentiment": score,
        "ingest_time": ingest_time.isoformat(),
        "source_message_id": msg_id
    }

    err2 = BQ.insert_rows_json(FINAL_TABLE, [final_row])
    if err2:
        logging.error("ERROR writing final row: %s", err2)
    else:
        logging.info("Final row saved for msg_id=%s", msg_id)