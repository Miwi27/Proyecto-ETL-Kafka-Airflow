import json
import os
import random
import time
from datetime import date, timedelta
from pathlib import Path

from kafka import KafkaProducer
import pandas as pd

BASE_DIR = Path(__file__).resolve().parent
CSV_PATH = Path(os.getenv("SAMPLE_DATA_PATH", BASE_DIR / "clickstream.csv"))

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
TOPIC_EVENTS = os.getenv("KAFKA_TOPIC_EVENTS", "tag_events")
ERROR_RATE = float(os.getenv("ERROR_RATE", "0.15"))
SLEEP_SECONDS = float(os.getenv("SLEEP_SECONDS", "1.0"))


def build_producer() -> KafkaProducer:
  servers = [s.strip() for s in BOOTSTRAP_SERVERS.split(",") if s.strip()]
  return KafkaProducer(
      bootstrap_servers=servers,
      acks="all",
      retries=5,
      retry_backoff_ms=500,
      linger_ms=20,
      batch_size=32768,
      value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode(
          "utf-8"
      ),
      key_serializer=lambda k: str(k).encode("utf-8") if k is not None else None,
  )


def inject_random_error(event: dict) -> dict:
  corrupted = dict(event)
  error_type = random.choice([
      "negative_clicks",
      "non_numeric_clicks",
      "invalid_date",
      "invalid_country",
      "missing_field",
  ])

  if error_type == "negative_clicks":
    corrupted["click_count"] = random.randint(-10, -1)
  elif error_type == "non_numeric_clicks":
    corrupted["click_count"] = "sin_numero"
  elif error_type == "invalid_date":
    corrupted["date_tag"] = "2026-99-99"
  elif error_type == "invalid_country":
    corrupted["country"] = random.choice(["", "   ", "Atlantida", None])
  elif error_type == "missing_field":
    field_to_drop = random.choice(["product_id", "user_id", "color"])
    corrupted.pop(field_to_drop, None)

  return corrupted


def main() -> None:
  if not CSV_PATH.exists():
    raise FileNotFoundError(f"No se encontró el archivo CSV en: {CSV_PATH}")

  df = pd.read_csv(CSV_PATH, sep=";")
  if df.empty:
    raise ValueError("El archivo clickstream.csv está vacío.")

  max_tag_id = int(df["tag_id"].max()) if "tag_id" in df.columns else 5000000
  current_tag_id = max_tag_id
  base_date = date.today()

  producer = build_producer()
  print(
      f"🚀 Productor iniciado -> Broker: {BOOTSTRAP_SERVERS} | Topic:"
      f" {TOPIC_EVENTS} | Tasa error: {ERROR_RATE:.0%}"
  )

  try:
    while True:
      for _, row in df.iterrows():
        current_tag_id += 1
        random_day = base_date - timedelta(days=random.randint(0, 6))

        event = {
            "tag_id": current_tag_id,
            "post_id": int(row["post_id"]),
            "product_id": int(row["product_id"]),
            "user_id": int(row["user_id"]),
            "date_tag": random_day.isoformat(),
            "color": str(row["color"]),
            "click_count": int(row["click_count"]),
            "country": str(row["country"]),
        }

        is_error = random.random() < ERROR_RATE
        payload = inject_random_error(event) if is_error else event
        key = str(payload.get("country") or "UNKNOWN")

        producer.send(TOPIC_EVENTS, key=key, value=payload)

        tag_label = "⚠️ [ERROR INYECTADO]" if is_error else "✅ [EVENTO]"
        print(
            f"{tag_label} tag_id={payload.get('tag_id')}"
            f" | country={payload.get('country')}"
            f" | clicks={payload.get('click_count')}"
            f" | date={payload.get('date_tag')}"
        )

        time.sleep(SLEEP_SECONDS)
  except KeyboardInterrupt:
    print("\n🛑 Simulación detenida por el usuario.")
  finally:
    producer.flush()
    producer.close()
    print("🔌 Productor de Kafka cerrado correctamente.")


if __name__ == "__main__":
  main()