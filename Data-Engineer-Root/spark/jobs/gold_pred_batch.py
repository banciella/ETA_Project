"""GOLD em lote: previsão da SPTrans x chegada real (versão SEM streaming).

Por que existe: no streaming, o join entre previsões e chegadas precisa guardar dados na
memória e o Spark não consegue usar predicted_ts (sem watermark) para limpar esse estado.
Isso gera o aviso "Cannot evaluate expression: predicted_ts". Em lote não há estado:
o Spark lê os Parquet da Silver, junta tudo de uma vez e grava. Mesmas regras do streaming.

Lê:   data/silver/predictions e data/silver/stop_arrivals
Grava: data/gold/prediction_vs_actual_batch (NÃO mexe no gold do streaming)
"""
import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

import schemas as S
import transforms as T

DATA = os.getenv("DATA_DIR", "/data")
OUT = os.path.join(DATA, "gold", "prediction_vs_actual_batch")


def build_pairs(preds, arrivals):
    p = preds.dropDuplicates(["line_code", "vehicle_id", "stop_id", "observed_ts", "predicted_ts"]).alias("p")
    a = (arrivals.dropDuplicates(["line_code", "vehicle_id", "stop_id", "arrival_ts"])
         .select(F.col("line_code").alias("a_line"), F.col("vehicle_id").alias("a_vehicle"),
                 F.col("stop_id").alias("a_stop"), "arrival_ts", "in_corridor", "min_dist_m").alias("a"))
    cond = ((F.col("p.line_code") == F.col("a.a_line")) & (F.col("p.vehicle_id") == F.col("a.a_vehicle"))
            & (F.col("p.stop_id") == F.col("a.a_stop"))
            & (F.col("a.arrival_ts") >= F.col("p.observed_ts"))
            & (F.col("a.arrival_ts") <= F.col("p.observed_ts") + F.expr("INTERVAL 90 MINUTES"))
            & (F.col("a.arrival_ts") >= F.col("p.predicted_ts") - F.expr(f"INTERVAL {T.MATCH_BEFORE_PREDICTED}"))
            & (F.col("a.arrival_ts") <= F.col("p.predicted_ts") + F.expr(f"INTERVAL {T.MATCH_AFTER_PREDICTED}")))
    j = p.join(a, cond, "inner").select(
        "p.line_code", "p.vehicle_id", "p.stop_id", "p.stop_name", "p.observed_ts", "p.predicted_ts",
        "a.arrival_ts", "a.in_corridor", "a.min_dist_m")
    # se uma previsão casar com mais de uma chegada, fica só a mais perto do horário previsto
    w = Window.partitionBy("line_code", "vehicle_id", "stop_id", "observed_ts", "predicted_ts").orderBy(
        F.abs(F.unix_timestamp("arrival_ts") - F.unix_timestamp("predicted_ts")))
    return (j.withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn")
            .withColumn("horizon_s", F.unix_timestamp("arrival_ts") - F.unix_timestamp("observed_ts"))
            .withColumn("official_error_s", F.unix_timestamp("predicted_ts") - F.unix_timestamp("arrival_ts"))
            .withColumn("dt", F.date_format(F.from_utc_timestamp("arrival_ts", T.SP_TZ), "yyyy-MM-dd")))


def summary(df):
    e = F.col("official_error_s") / 60.0
    print("pares:", df.count(), "| linhas (cl):", df.select("line_code").distinct().count())
    faixa = (F.when(F.col("horizon_s") < 300, "0-5 min").when(F.col("horizon_s") < 600, "5-10 min")
             .when(F.col("horizon_s") < 1200, "10-20 min").when(F.col("horizon_s") < 2400, "20-40 min")
             .otherwise("40-90 min"))
    (df.withColumn("faixa", faixa).groupBy("faixa")
       .agg(F.count("*").alias("pares"), F.round(F.percentile_approx(e, 0.5), 2).alias("mediana_min"),
            F.round(F.avg(F.abs(e)), 2).alias("erro_abs_medio_min"))
       .orderBy("faixa").show(truncate=False))


def main():
    spark = (SparkSession.builder.appName("eta-sp-gold-pred-batch")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    preds = spark.read.schema(S.SILVER_PREDICTIONS).parquet(os.path.join(DATA, "silver", "predictions"))
    arrs = spark.read.schema(S.SILVER_ARRIVALS).parquet(os.path.join(DATA, "silver", "stop_arrivals"))
    pairs = build_pairs(preds, arrs)
    pairs.write.mode("overwrite").partitionBy("dt").parquet(OUT)
    summary(spark.read.parquet(OUT))


if __name__ == "__main__":
    main()
