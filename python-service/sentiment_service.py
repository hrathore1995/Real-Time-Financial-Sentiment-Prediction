"""
Sentiment scoring service.

This is the one Python component in the pipeline -- everything else
(ingestion, routing/filtering, real-time serving) is Go. This service:

  1. Consumes enriched financial news from the 'enriched-news' Kafka topic.
  2. Runs each headline through a HuggingFace sentiment classifier.
  3. Persists the result to Postgres for durability/audit.
  4. Republishes to 'sentiment-results' for the Go aggregator to fold into
     its live rolling averages.
"""

import json
import logging
import os
import signal
import time
from datetime import datetime, timezone

import psycopg2
from kafka import KafkaConsumer, KafkaProducer
from transformers import pipeline

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("sentiment-service")

KAFKA_BROKERS = os.getenv("KAFKA_BROKERS", "localhost:9092").split(",")
POSTGRES_DSN = os.getenv(
    "POSTGRES_DSN",
    "host=localhost port=5432 dbname=sentiment user=sentiment password=sentiment",
)

INPUT_TOPIC = "enriched-news"
OUTPUT_TOPIC = "sentiment-results"
CONSUMER_GROUP = "sentiment-service"


def connect_postgres(retries: int = 10, delay: float = 3.0):
    """Postgres may still be starting up when this service does -- retry
    a few times instead of crash-looping immediately."""
    last_err = None
    for attempt in range(retries):
        try:
            conn = psycopg2.connect(POSTGRES_DSN)
            conn.autocommit = True
            return conn
        except psycopg2.OperationalError as e:
            last_err = e
            log.warning("postgres not ready yet (attempt %d/%d): %s", attempt + 1, retries, e)
            time.sleep(delay)
    raise last_err


def persist(conn, result: dict) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO sentiment_results
                (id, title, link, source, tickers, sentiment_label, sentiment_score, processed_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (id) DO NOTHING
            """,
            (
                result["id"],
                result["title"],
                result["link"],
                result["source"],
                result["tickers"],
                result["sentiment_label"],
                result["sentiment_score"],
                result["processed_at"],
            ),
        )


def main() -> None:
    log.info("loading sentiment model (first run downloads ~250MB, cached after that)...")
    classifier = pipeline(
        "sentiment-analysis",
        model="distilbert-base-uncased-finetuned-sst-2-english",
    )

    log.info("connecting to postgres...")
    conn = connect_postgres()

    log.info("connecting to kafka brokers: %s", KAFKA_BROKERS)
    consumer = KafkaConsumer(
        INPUT_TOPIC,
        bootstrap_servers=KAFKA_BROKERS,
        group_id=CONSUMER_GROUP,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        auto_offset_reset="latest",
        enable_auto_commit=True,
    )
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    running = True

    def handle_shutdown(signum, frame):
        nonlocal running
        log.info("shutdown signal received, finishing current batch...")
        running = False

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    log.info("sentiment service ready, waiting for enriched news...")

    while running:
        # Poll with a timeout (rather than blocking on `for msg in consumer`)
        # so the shutdown signal is checked regularly even when the topic is
        # quiet.
        records = consumer.poll(timeout_ms=1000, max_records=20)
        for _, messages in records.items():
            for message in messages:
                news = message.value
                title = news.get("title", "")
                if not title:
                    continue

                try:
                    prediction = classifier(title[:512])[0]
                except Exception:
                    log.exception("classification failed for %r", title)
                    continue

                result = {
                    "id": news["id"],
                    "title": news["title"],
                    "link": news.get("link", ""),
                    "source": news.get("source", ""),
                    "tickers": news.get("tickers", []),
                    "sentiment_label": prediction["label"],
                    "sentiment_score": float(prediction["score"]),
                    "processed_at": datetime.now(timezone.utc).isoformat(),
                }

                try:
                    persist(conn, result)
                except Exception:
                    log.exception("failed to persist result for %s", result["id"])

                producer.send(OUTPUT_TOPIC, result)
                log.info(
                    "%s -> %s (%.2f) [%s]",
                    result["tickers"],
                    result["sentiment_label"],
                    result["sentiment_score"],
                    title[:70],
                )

    consumer.close()
    producer.flush()
    producer.close()
    conn.close()
    log.info("sentiment service stopped")


if __name__ == "__main__":
    main()
