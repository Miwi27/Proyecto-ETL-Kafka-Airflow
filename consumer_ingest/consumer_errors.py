import json
import os

from dotenv import load_dotenv
from kafka import KafkaConsumer
import psycopg2

load_dotenv()

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
TOPIC_ERRORS = os.getenv("KAFKA_TOPIC_ERRORS", "tag_errors")
GROUP_ID = os.getenv("KAFKA_ERRORS_GROUP_ID", "tag-errors-postgres-group")

PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5433"))
PG_DB = os.getenv("POSTGRES_DB", "etl_warehouse")
PG_USER = os.getenv("POSTGRES_USER", "etl_user")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "")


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
      TOPIC_ERRORS,
      bootstrap_servers=servers,
      group_id=GROUP_ID,
      auto_offset_reset="earliest",
      enable_auto_commit=False,
      max_poll_records=100,
      max_poll_interval_ms=300000,
      value_deserializer=lambda x: json.loads(x.decode("utf-8", errors="replace")),
  )


def main() -> None:
  conn = get_pg_connection()
  cursor = conn.cursor()
  consumer = build_consumer()

  print(
      f"🛠️ Consumidor de errores activo -> Topic: '{TOPIC_ERRORS}' | DB:"
      f" {PG_HOST}:{PG_PORT}/{PG_DB}"
  )

  try:
    for message in consumer:
      data = message.value if isinstance(message.value, dict) else {}
      raw_payload = data.get("raw_payload", json.dumps(data, ensure_ascii=False))
      if not isinstance(raw_payload, str):
        raw_payload = json.dumps(raw_payload, ensure_ascii=False)
      error_reason = str(data.get("error_reason", "Motivo no especificado"))

      insert_query = """
                INSERT INTO raw.tag_errors (raw_payload, error_reason)
                VALUES (%s, %s)
            """
      cursor.execute(insert_query, (raw_payload, error_reason))
      conn.commit()
      consumer.commit()
      print(f"❌ [RAW ERROR GUARDADO] Motivo: {error_reason}")

  except KeyboardInterrupt:
    print("\n🛑 Consumidor de errores detenido por el usuario.")
  finally:
    cursor.close()
    conn.close()
    consumer.close()
    print("🔌 Conexiones del consumidor de errores cerradas.")


if __name__ == "__main__":
  main()