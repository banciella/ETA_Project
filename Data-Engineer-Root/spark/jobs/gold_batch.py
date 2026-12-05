"""GOLD em lote: tabela de TREINO do modelo (tempo de trecho entre paradas).

Por que lote e não streaming? Pra saber o tempo de um trecho eu preciso olhar a
chegada ANTERIOR do mesmo ônibus (função de janela 'lag'), e isso o Structured
Streaming não suporta. Padrão de mercado: ingestão em streaming + features em lote.
Esse script é exatamente o tipo de tarefa que o Airflow vai agendar depois.

Saída: data/gold/segment_travel_times (particionada por dt)
"""
import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

import schemas as S
import transforms as T

DATA = os.getenv("DATA_DIR", "/data")


def build_segments(arrivals, stops, weather):
    w = Window.partitionBy("line_code", "vehicle_id").orderBy("arrival_ts")
    a = (arrivals.dropDuplicates(["line_code", "vehicle_id", "stop_id", "arrival_ts"])
         .withColumn("from_stop", F.lag("stop_id").over(w))
         .withColumn("from_ts", F.lag("arrival_ts").over(w))
         .withColumn("from_in_corridor", F.lag("in_corridor").over(w))
         .where(F.col("from_stop").isNotNull() & (F.col("from_stop") != F.col("stop_id"))))
    a = a.withColumn("travel_s", F.unix_timestamp("arrival_ts") - F.unix_timestamp("from_ts"))
    # trecho entre paradas vizinhas leva segundos/minutos; > 20 min = buraco de GPS ou fim de viagem
    a = a.where((F.col("travel_s") > 0) & (F.col("travel_s") <= 1200))

    st = stops.select(F.col("cl").alias("s_line"), F.col("cp").alias("s_stop"), F.col("py").alias("lat"), F.col("px").alias("lon"))
    a = (a.join(st.alias("f"), (F.col("line_code") == F.col("f.s_line")) & (F.col("from_stop") == F.col("f.s_stop")))
         .select(a["*"], F.col("f.lat").alias("from_lat"), F.col("f.lon").alias("from_lon")))
    a = (a.join(st.alias("t"), (F.col("line_code") == F.col("t.s_line")) & (F.col("stop_id") == F.col("t.s_stop")))
         .select(a["*"], F.col("t.lat").alias("to_lat"), F.col("t.lon").alias("to_lon")))

    local = F.from_utc_timestamp("from_ts", T.SP_TZ)
    seg = (a.withColumn("distance_m", T.haversine_expr(F.col("from_lat"), F.col("from_lon"), F.col("to_lat"), F.col("to_lon")))
           .withColumn("speed_kmh", F.col("distance_m") / F.col("travel_s") * 3.6)
           .withColumn("hour_local", F.hour(local))
           .withColumn("dow", F.dayofweek(local))  # 1=domingo ... 7=sábado
           .withColumn("is_weekend", F.col("dow").isin(1, 7))
           .withColumn("is_peak", (~F.col("is_weekend")) & (F.col("hour_local").between(6, 8) | F.col("hour_local").between(17, 19)))
           .withColumn("segment_in_corridor", F.coalesce(F.col("from_in_corridor") & F.col("in_corridor"), F.lit(False)))
           .withColumn("hour_bucket", F.date_trunc("hour", "from_ts")))

    wx = (weather.withColumn("hour_bucket", F.date_trunc("hour", "obs_ts"))
          .groupBy("hour_bucket")
          .agg(F.avg("precipitation_mm").alias("precipitation_mm"), F.avg("temperature_c").alias("temperature_c"),
               F.max("weather_code").alias("weather_code"), F.avg("wind_kmh").alias("wind_kmh")))
    seg = (seg.join(wx, "hour_bucket", "left")
           .withColumn("is_raining", F.coalesce(F.col("precipitation_mm") > 0.1, F.lit(False)))
           .withColumn("weather_missing", F.col("precipitation_mm").isNull()))

    return seg.select("line_code", "vehicle_id", "from_stop", "stop_id", "from_ts", "arrival_ts", "travel_s",
                      "distance_m", "speed_kmh", "hour_local", "dow", "is_weekend", "is_peak",
                      "segment_in_corridor", "precipitation_mm", "is_raining", "temperature_c",
                      "weather_code", "wind_kmh", "weather_missing", "dt") \
              .withColumnRenamed("stop_id", "to_stop")


def main():
    spark = (SparkSession.builder.appName("eta-sp-gold-batch")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    arrivals = spark.read.schema(S.SILVER_ARRIVALS).parquet(os.path.join(DATA, "silver", "stop_arrivals"))
    stops = spark.read.schema(S.STOPS).json(os.path.join(DATA, "reference", "stops.jsonl"))
    weather_path = os.path.join(DATA, "silver", "weather")
    if os.path.exists(weather_path):
        weather = spark.read.parquet(weather_path)
    else:
        weather = spark.createDataFrame([], "obs_ts timestamp, precipitation_mm double, temperature_c double, weather_code int, wind_kmh double")
    seg = build_segments(arrivals, stops, weather)
    seg.write.mode("overwrite").partitionBy("dt").parquet(os.path.join(DATA, "gold", "segment_travel_times"))
    print("segment_travel_times:", spark.read.parquet(os.path.join(DATA, "gold", "segment_travel_times")).count(), "linhas")


if __name__ == "__main__":
    main()
