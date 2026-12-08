# UrgenceNet: Big Data pipeline for a hospital network

Synthetic emergency-room events of a 40-facility network (4 cities, 3 hospital groups).
Chain: `producer.py` -> Kafka -> Spark Structured Streaming -> MinIO (Bronze -> Silver -> Gold) -> GraphFrames (PySpark) and GraphX (Scala).

## Versions
| Component | Version |
|---|---|
| Spark / PySpark | 3.5.1 (Scala 2.12.18, Java 11) |
| Delta Lake | 3.2.0 |
| GraphFrames | 0.8.3-spark3.5-s_2.12 (jar) + `graphframes` 0.6 (Python) |
| Kafka | 3.7.0 (KRaft, 1 broker, topic `urgences` with 3 partitions) |
| MinIO | Bitnami legacy 2025.7.23 (S3 API on port 9000, bucket `lake`) |

## Repository layout
- `docker-compose.yml`, `Dockerfile`: Kafka, Spark master + 2 workers, MinIO, Jupyter (PySpark)
- `scripts/download_jars.sh`: jars for S3A, Delta, Kafka and GraphFrames
- `work/producer.py`: data generator (`--mode file` for the history, `--mode kafka` for the stream)
- `work/common.py`: shared Spark session (S3A, Delta) and schemas
- `work/part1_2_cluster_rdd.py`: Part 1 (cluster check) and Part 2 (RDD)
- `work/part3_dataframes_sql.ipynb`: Part 3, DataFrames, SQL, joins, UDF, self-join
- `work/part3_silver_dedup.ipynb`: Part 3, deduplication and Silver Parquet
- `work/part3_explain_and_session_windows.ipynb`: Part 3 `explain(True)`, batch session windows
- `work/part4_5_streaming_pipeline.ipynb`: Parts 4 and 5 (Kafka stream, Bronze, Silver, windows, Delta Gold, restart)
- `work/part6_graphs.ipynb`: Part 6 GraphFrames, anomaly rules, exports
- `work/graphx.scala`: Part 6 GraphX (degrees, connected components, PageRank)
- `docs/screenshots/`: proofs, numbered by part

## Run
~~~bash
./scripts/download_jars.sh
docker compose build spark-master && docker compose up -d
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic urgences --partitions 3 --replication-factor 1
mc alias set local http://localhost:9000 minioadmin minioadmin    # bucket "lake" is created automatically
docker compose exec jupyter pip3 install kafka-python
docker compose exec jupyter python3 /work/producer.py --mode file --n 50000   # writes work/facilities.json and work/urgences_history.jsonl
mc cp work/urgences_history.jsonl local/lake/bronze/history/
~~~

1. Parts 1-2: `docker compose exec jupyter python3 /work/part1_2_cluster_rdd.py`
2. Part 3: open Jupyter (http://localhost:8888) and run the three `part3_*` notebooks.
3. Parts 4-5: start the stream with `docker compose exec -d jupyter python3 /work/producer.py --mode kafka --rate 20`, then run `part4_5_streaming_pipeline.ipynb`.
4. Part 6: in `part6_graphs.ipynb` run the graph-tables cell first, then GraphX, then the rest of the notebook (anomalies and picture use the GraphX metrics):

~~~bash
docker compose exec jupyter /opt/spark/bin/spark-shell --master spark://spark-master:7077 --conf spark.driver.host=jupyter --conf spark.executor.memory=768m -i /work/graphx.scala
~~~

## Notes
- Spark Master UI: http://localhost:8080 (2 workers). Application UI: http://localhost:4040.
- Only one Spark session can run at a time (a session reserves all 4 cores): stop the previous one first.
- The MinIO image used here has no web console; use `mc` (`mc ls --recursive local/lake/`).
- Lake layout: `bronze/` raw, `silver/` clean, `gold/` KPIs (`kpi_facility_10min`, `graph_analysis`), `checkpoints/`.

## Proofs (docs/screenshots)
- Part 1: `01` Spark master with 2 workers, `02` bucket `lake`
- Part 2: `03` DAG and stages of the RDD job
- Part 3: `04` Spark UI jobs, `15`-`19` SQL plan (BroadcastHashJoin, shuffle), `22` `explain(True)`
- Part 4: `05`, `06` console micro-batches, `07` Bronze JSON files, `08` complete-mode counts
- Part 5: `09` Silver Parquet, `10` Delta Gold + `DESCRIBE HISTORY` + late events dropped, `20` lake layers, `21` restart offsets, `23` consumer groups (empty: Spark keeps its offsets in the checkpoint)
- Part 6: `11` graph model and transfers between groups, `12` GraphFrames motifs and degrees, `13` GraphX, `14` Parquet exports (`work/graph_ghtnord.png`: sub-graph picture)
