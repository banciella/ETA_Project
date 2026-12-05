"""App Spark Structured Streaming: Kafka -> Bronze -> Silver -> Gold.

Roda 6 consultas (queries) contínuas dentro de UMA aplicação Spark (economiza RAM):
  1. bronze_raw           Kafka (3 tópicos) -> data/bronze/raw          (cópia fiel, pra reprocessar)
  2. silver_positions     Kafka -> data/silver/positions                (1 linha por ônibus/GPS)
  3. silver_predictions   Kafka -> data/silver/predictions              (1 linha por previsão)
  4. silver_weather       Kafka -> data/silver/weather
  5. silver_arrivals      silver/positions -> data/silver/stop_arrivals (chegada real nas paradas)
  6. gold_pred_vs_actual  silver/predictions + silver/stop_arrivals -> data/gold/prediction_vs_actual
Linhas ruins vão para data/dead_letter/<tabela>. Checkpoints em data/_checkpoints.
"""
import json
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import schemas as S
import transforms as T

DATA = os.getenv("DATA_DIR", "/data")
CONFIG = os.getenv("CONFIG_DIR", "/app/config")
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
TOPICS = {"positions": "sptrans.positions.raw", "predictions": "sptrans.predictions.raw",
          "weather": "weather.current.raw"}


def path(*p):
    return os.path.join(DATA, *p)


def kafka_stream(spark, topics):
    return (spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", ",".join(topics))
            .option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false")
            .option("maxOffsetsPerTrigger", 2000)
            .load())


def silver_writer(name, valid_cols):
    """foreachBatch: em cada micro-lote separa válidos (silver) e inválidos (dead-letter)."""
    def _write(batch_df, batch_id):
        batch_df.persist()
        bad = batch_df.where(F.col("dq_error").isNotNull())
        good = batch_df.where(F.col("dq_error").isNull())
        (bad.select("event_id", "dq_error", "raw", F.lit(batch_id).alias("batch_id"),
                    F.current_timestamp().alias("written_at"))
         .write.mode("append").parquet(path("dead_letter", name)))
        good.select(*valid_cols).write.mode("append").partitionBy("dt").parquet(path("silver", name))
        batch_df.unpersist()
    return _write


def dt_col(ts_col):
    return F.date_format(F.from_utc_timestamp(ts_col, T.SP_TZ), "yyyy-MM-dd").alias("dt")


def main():
    spark = (SparkSession.builder.appName("eta-sp-streaming")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.streaming.stateStore.providerClass",
                     "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    with open(os.path.join(CONFIG, "region.json"), encoding="utf-8") as f:
        radius = float(json.load(f)["stop_arrival_radius_m"])
    stops = spark.read.schema(S.STOPS).json(path("reference", "stops.jsonl")).cache()
    if stops.count() == 0:
        raise SystemExit("stops.jsonl vazio. Rode o discover_region.py primeiro.")

    # o leitor de arquivos em streaming precisa que as pastas existam
    for d in [("silver", "positions"), ("silver", "predictions"), ("silver", "stop_arrivals")]:
        os.makedirs(path(*d), exist_ok=True)

    # 1) BRONZE: guarda tudo como chegou
    (kafka_stream(spark, TOPICS.values())
     .select("topic", "partition", "offset", F.col("timestamp").alias("kafka_ts"),
             F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("value"),
             F.date_format("timestamp", "yyyy-MM-dd").alias("dt"))
     .writeStream.queryName("bronze_raw").format("parquet")
     .option("path", path("bronze", "raw")).option("checkpointLocation", path("_checkpoints", "bronze_raw"))
     .partitionBy("topic", "dt").trigger(processingTime="60 seconds").start())

    # 2-4) SILVER: parse + dedup (com watermark) + dead-letter
    def silver(name, topic, explode_fn, ts_col, valid_cols, trigger):
        df = explode_fn(T.parse_envelope(kafka_stream(spark, [topic])))
        df = df.withWatermark(ts_col, "15 minutes").dropDuplicatesWithinWatermark(["dedup_key"])
        df = df.withColumn("dt", dt_col(F.col(ts_col)))
        (df.writeStream.queryName(f"silver_{name}").foreachBatch(silver_writer(name, valid_cols))
         .option("checkpointLocation", path("_checkpoints", f"silver_{name}"))
         .trigger(processingTime=trigger).start())

    silver("positions", TOPICS["positions"], T.explode_positions, "fetched_ts",
           [f.name for f in S.SILVER_POSITIONS.fields], "30 seconds")
    silver("predictions", TOPICS["predictions"], T.explode_predictions, "observed_ts",
           [f.name for f in S.SILVER_PREDICTIONS.fields], "60 seconds")
    silver("weather", TOPICS["weather"], T.explode_weather, "fetched_ts",
           ["event_id", "point_name", "obs_ts", "temperature_c", "precipitation_mm", "rain_mm",
            "weather_code", "cloud_cover_pct", "wind_kmh", "dt"], "5 minutes")

    # 5) SILVER: chegadas reais (lê a silver de posições como stream de arquivos)
    pings = (spark.readStream.schema(S.SILVER_POSITIONS).option("maxFilesPerTrigger", 50)
             .parquet(path("silver", "positions")))
    (T.detect_stop_arrivals(pings, stops, radius)
     .writeStream.queryName("silver_arrivals").outputMode("append").format("parquet")
     .option("path", path("silver", "stop_arrivals"))
     .option("checkpointLocation", path("_checkpoints", "silver_arrivals"))
     .partitionBy("dt").trigger(processingTime="60 seconds").start())

    # 6) GOLD: previsão oficial x chegada real
    preds = spark.readStream.schema(S.SILVER_PREDICTIONS).option("maxFilesPerTrigger", 50).parquet(path("silver", "predictions"))
    arrs = spark.readStream.schema(S.SILVER_ARRIVALS).option("maxFilesPerTrigger", 50).parquet(path("silver", "stop_arrivals"))
    (T.join_predictions_with_arrivals(preds, arrs)
     .writeStream.queryName("gold_pred_vs_actual").outputMode("append").format("parquet")
     .option("path", path("gold", "prediction_vs_actual"))
     .option("checkpointLocation", path("_checkpoints", "gold_pred_vs_actual"))
     .partitionBy("dt").trigger(processingTime="2 minutes").start())

    print("Streaming no ar. Queries:", [q.name for q in spark.streams.active], flush=True)
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
