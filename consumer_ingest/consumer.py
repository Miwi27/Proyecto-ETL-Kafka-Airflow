import json
import os
from datetime import datetime

from dotenv import load_dotenv
from kafka import KafkaConsumer, KafkaProducer
import psycopg2
from psycopg2.extras import execute_values

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
TOPIC_EVENTS = os.getenv("KAFKA_TOPIC_EVENTS", "tag_events")
TOPIC_ERRORS = os.getenv("KAFKA_TOPIC_ERRORS", "tag_errors")
GROUP_ID = os.getenv("KAFKA_INGEST_GROUP_ID", "tag-events-ingest-group")
BATCH_SIZE = int(os.getenv("INGEST_BATCH_SIZE", "20"))

PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5433"))
PG_DB = os.getenv("POSTGRES_DB", "etl_warehouse")
PG_USER = os.getenv("POSTGRES_USER", "etl_user")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "")

REQUIRED_FIELDS = [
    "tag_id",
    "post_id",
    "product_id",
    "user_id",
    "date_tag",
    "color",
    "click_count",
    "country",
]
VALID_COUNTRIES = {"España", "Francia", "UK", "EEUU", "Argentina"}


def get_pg_connection():
  return psycopg2.connect(
      host=PG_HOST,
      port=PG_PORT,
      dbname=PG_DB,
      user=PG_USER,
      password=PG_PASSWORD,
  )


def build_consumer() -> KafkaConsumer:
  servers = [s.strip() for s in BOOTSTRAP_SERVERS.split(",") if s.strip()]
  return KafkaConsumer(
      TOPIC_EVENTS,
      bootstrap_servers=servers,
      group_id=GROUP_ID,
      auto_offset_reset="earliest",
      enable_auto_commit=False,
      max_poll_records=100,
      max_poll_interval_ms=300000,
      value_deserializer=lambda x: x.decode("utf-8", errors="replace"),
  )


def build_error_producer() -> KafkaProducer:
  servers = [s.strip() for s in BOOTSTRAP_SERVERS.split(",") if s.strip()]
  return KafkaProducer(
      bootstrap_servers=servers,
      acks="all",
      retries=5,
      value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode(
          "utf-8"
      ),
  )


def format_error(code: int, message: str) -> str:
  return f"ERROR ({code}): {message}"


def validate_event(raw_text: str) -> tuple[bool, dict | None, str | None]:
  try:
    data = json.loads(raw_text)
  except json.JSONDecodeError as exc:
    return False, None, format_error(400, f"JSON inválido: {exc}")

  if not isinstance(data, dict):
    return False, None, format_error(400, "El mensaje no es un objeto JSON")

  for field in REQUIRED_FIELDS:
    if field not in data or data[field] is None:
      return (
          False,
          None,
          format_error(401, f"Campo obligatorio faltante o nulo: {field}"),
      )

  try:
    tag_id = int(data["tag_id"])
    post_id = int(data["post_id"])
    product_id = int(data["product_id"])
    user_id = int(data["user_id"])
  except (ValueError, TypeError):
    return False, None, format_error(402, "IDs no numéricos o inválidos")

  if isinstance(data["click_count"], bool):
    return (
        False,
        None,
        format_error(403, "click_count no puede ser booleano"),
    )
  try:
    click_count = int(data["click_count"])
  except (ValueError, TypeError):
    return (
        False,
        None,
        format_error(403, f"click_count no numérico: {data['click_count']}"),
    )

  if click_count < 0:
    return (
        False,
        None,
        format_error(404, f"click_count negativo: {click_count}"),
    )

  date_str = str(data["date_tag"]).strip()
  try:
    parsed_date = datetime.strptime(date_str, "%Y-%m-%d").date().isoformat()
  except ValueError:
    return (
        False,
        None,
        format_error(405, f"date_tag inválida: {data['date_tag']}"),
    )

  country = str(data["country"]).strip()
  if not country or country not in VALID_COUNTRIES:
    return (
        False,
        None,
        format_error(406, f"País inválido o vacío: '{data['country']}'"),
    )

  color = str(data["color"]).strip()
  if not color:
    return False, None, format_error(407, "color vacío")

  normalized = {
      "tag_id": tag_id,
      "post_id": post_id,
      "product_id": product_id,
      "user_id": user_id,
      "date_tag": parsed_date,
      "color": color,
      "click_count": click_count,
      "country": country,
  }
  return True, normalized, None


def flush_raw_events(conn, cursor, batch: list[tuple]) -> None:
  if not batch:
    return
  insert_query = """
        INSERT INTO raw.tag_events (
            tag_id, post_id, product_id, user_id, date_tag, color, click_count, country
        )
        VALUES %s
    """
  execute_values(cursor, insert_query, batch)
  conn.commit()


def main() -> None:
  conn = get_pg_connection()
  cursor = conn.cursor()
  consumer = build_consumer()
  error_producer = build_error_producer()

  batch: list[tuple] = []
  print(
      f"📥 Consumidor de ingesta activo -> Topic: '{TOPIC_EVENTS}' | Errores:"
      f" '{TOPIC_ERRORS}' | DB: {PG_HOST}:{PG_PORT}/{PG_DB}"
  )

  try:
    for message in consumer:
      raw_text = message.value
      is_valid, clean_data, reason = validate_event(raw_text)

      if is_valid and clean_data is not None:
        batch.append((
            clean_data["tag_id"],
            clean_data["post_id"],
            clean_data["product_id"],
            clean_data["user_id"],
            clean_data["date_tag"],
            clean_data["color"],
            clean_data["click_count"],
            clean_data["country"],
        ))
        if len(batch) >= BATCH_SIZE:
          flush_raw_events(conn, cursor, batch)
          error_producer.flush()
          consumer.commit()
          print(
              f"📦 [RAW INSERTADO] {len(batch)} eventos guardados en"
              " raw.tag_events."
          )
          batch.clear()
      else:
        error_payload = {
            "raw_payload": raw_text,
            "error_reason": reason or "Error de validación",
        }
        error_producer.send(TOPIC_ERRORS, value=error_payload)
        error_producer.flush()
        consumer.commit()
        print(f"⚠️ [ENVIADO A {TOPIC_ERRORS}] Motivo: {reason}")

  except KeyboardInterrupt:
    if batch:
      flush_raw_events(conn, cursor, batch)
      error_producer.flush()
      consumer.commit()
      print(
          f"📦 [LOTE FINAL INSERTADO] {len(batch)} eventos guardados en"
          " raw.tag_events."
      )
    print("\n🛑 Consumidor de ingesta detenido por el usuario.")
  finally:
    cursor.close()
    conn.close()
    error_producer.close()
    consumer.close()
    print("🔌 Conexiones del consumidor de ingesta cerradas.")


if __name__ == "__main__":
  main()