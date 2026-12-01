consumer_errors
```bash
$env:KAFKA_BOOTSTRAP_SERVERS="localhost:29092"
$env:POSTGRES_HOST="localhost"
python .\consumer_ingest\consumer_errors.py
```

consumer
```bash
$env:KAFKA_BOOTSTRAP_SERVERS="localhost:29092"
$env:POSTGRES_HOST="localhost"
python .\consumer_ingest\consumer.py
```

consumer_errors
```bash
$env:KAFKA_BOOTSTRAP_SERVERS="localhost:29092"
python .\producer\generator.py
```

```bash
# Parar los tres servicios de simulación/ingesta
docker compose stop producer consumer_valid consumer_errors

# Volver a encenderlos cuando quieras flujo continuo
docker compose start producer consumer_valid consumer_errors
```