# Real-Time-News-Pipeline

This project is a **serverless, event-driven data pipeline** on **Google Cloud Platform** that fetches news every hour, processes it, applies sentiment tagging, and stores both **raw** and **cleaned** data in **BigQuery**.

## 🚀 Architecture

```
Cloud Scheduler (hourly trigger)
        │
        ▼
Cloud Run Producer  ──► Pub/Sub Topic ──► Eventarc ──► Cloud Run Consumer
                                                        │
                                                        ├──► BigQuery: news_raw
                                                        └──► BigQuery: news_sentiments
```

* **Producer** → Calls NewsData API → Publishes each article to Pub/Sub
* **Consumer** → Triggered by Eventarc → Decodes → Cleans → Scores sentiment → Stores in BigQuery
* **news_raw** → Raw JSON audit layer
* **news_sentiments** → Clean / enriched analytics layer

## 🧩 Components Used

* **Cloud Scheduler**
* **Cloud Run (Producer + Consumer)**
* **Pub/Sub**
* **Eventarc**
* **BigQuery**

## 🗄️ BigQuery Tables

### **news_raw**

* `raw_payload` (JSON)
* `published_at`
* `source`
* `ingest_time`
* `message_id`

### **news_sentiments**

* `title`
* `description`
* `published_at`
* `source`
* `sentiment`
* `ingest_time`
* `source_message_id`

## 📝 High-Level Flow

1. Cloud Scheduler triggers **Producer** every hour
2. Producer fetches external news API
3. Publishes each article to **Pub/Sub**
4. Eventarc sends each message to **Consumer**
5. Consumer:

   * decodes JSON
   * stores raw JSON
   * extracts / cleans fields
   * applies simple sentiment
   * writes final data to **BigQuery**

## 📦 Tech Stack

* **Python**
* **Cloud Run (Gen2)**
* **Pub/Sub**
* **Eventarc**
* **BigQuery**
