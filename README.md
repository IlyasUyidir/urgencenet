# UrgenceNet: Big Data pipeline for a hospital network

Synthetic emergency-room data of a 40-facility hospital network (3 hospital groups, 4 cities).
`producer.py` -> Kafka -> Spark Structured Streaming -> MinIO (Bronze -> Silver -> Gold) -> GraphFrames (PySpark) and GraphX (Scala).

## Versions
| Component | Version |
|---|---|
| Spark / PySpark | 3.5.1 (Scala 2.12.18, Java 11) |
| Delta Lake | 3.2.0 |
| GraphFrames | 0.8.3-spark3.5-s_2.12 (jar) + `graphframes` 0.6 (Python) |
| Kafka | 3.7.0 (KRaft, 1 broker) |
| MinIO | Bitnami legacy 2025.7.23 (S3 API on :9000) |

## Requirements
Docker Desktop (6 GB RAM allocated), `curl`, MinIO client (`brew install minio-mc`).

## Run
```bash
./scripts/download_jars.sh                       # jars for S3, Delta, Kafka, GraphFrames
docker compose build spark-master && docker compose up -d
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic urgences --partitions 3 --replication-factor 1
mc alias set local http://localhost:9000 minioadmin minioadmin    # bucket "lake" is created automatically
docker compose exec jupyter pip3 install kafka-python
docker compose exec jupyter python3 /work/producer.py --mode file --n 50000   # writes work/facilities.json + urgences_history.jsonl
mc cp work/urgences_history.jsonl local/lake/bronze/history/
```
Then open Jupyter at http://localhost:8888 and run the notebooks in `work/`:
- Parts 2-3 (RDD, DataFrames/SQL, Silver Parquet)
- Parts 4-5 (start the stream first: `docker compose exec -d jupyter python3 /work/producer.py --mode kafka --rate 20`)
- Part 6 GraphFrames (PySpark)

GraphX (Scala), after stopping the Spark session of the notebook:
```bash
docker compose exec jupyter /opt/spark/bin/spark-shell --master spark://spark-master:7077 --conf spark.driver.host=jupyter --conf spark.executor.memory=768m -i /work/graphx.scala
```

## Notes
- Spark Master UI: http://localhost:8080 (2 workers). Application UI: http://localhost:4040.
- Only one Spark session can run at a time (a session reserves all 4 cores).
- `work/common.py` holds the shared Spark session (S3A, Delta) and schemas.
- Lake layout: `bronze/` raw, `silver/` clean, `gold/` KPIs and graph results, `checkpoints/`.
