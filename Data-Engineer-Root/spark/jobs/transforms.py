"""Transformações puras (recebem DataFrame, devolvem DataFrame).
Separadas do 'encanamento' pra ficar fácil de ler e testar."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from schemas import ENVELOPE, POSITIONS_PAYLOAD, PREDICTIONS_PAYLOAD, WEATHER_PAYLOAD

SP_TZ = "America/Sao_Paulo"
SP_BOUNDS = (-24.1, -23.3, -47.0, -46.3)  # caixa grosseira da cidade de SP

# Janela aceita entre a chegada real e o horário que a SPTrans previu.
# Sem ela, uma previsão cujo ônibus "passou sem ser visto" pelo GPS casava com a PASSAGEM SEGUINTE
# do mesmo ônibus na mesma parada (~80 min depois), gerando erros falsos de -80 min.
MATCH_BEFORE_PREDICTED = "15 MINUTES"  # chegou até 15 min ANTES do previsto
MATCH_AFTER_PREDICTED = "20 MINUTES"   # chegou até 20 min DEPOIS do previsto


def parse_envelope(kafka_df: DataFrame) -> DataFrame:
    """value (bytes) do Kafka -> colunas do envelope."""
    env = F.from_json(F.col("value").cast("string"), ENVELOPE)
    return (kafka_df
            .select(F.col("value").cast("string").alias("raw"), env.alias("e"))
            .select("raw", "e.*")
            .withColumn("fetched_ts", F.to_timestamp("fetched_at")))


def haversine_expr(lat1, lon1, lat2, lon2):
    """Distância em metros como expressão Spark (mesma fórmula de common/geo.py)."""
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    a = F.sin(dlat / 2) ** 2 + F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2
    return F.lit(2 * 6_371_000.0) * F.asin(F.sqrt(a))


def _valid_coords(lat, lon):
    return lat.between(SP_BOUNDS[0], SP_BOUNDS[1]) & lon.between(SP_BOUNDS[2], SP_BOUNDS[3])


def explode_positions(env_df: DataFrame) -> DataFrame:
    """1 evento (1 linha da API) -> 1 linha por ônibus. Linhas inválidas ficam com
    dq_error preenchido (vão pra dead-letter) em vez de sumirem caladas."""
    p = F.from_json("payload", POSITIONS_PAYLOAD)
    df = (env_df.withColumn("p", p)
          .withColumn("v", F.explode_outer("p.vs"))
          .select("event_id", "raw", "fetched_ts",
                  F.col("key").cast("long").alias("line_code"),
                  F.col("v.p").alias("vehicle_id"), F.col("v.a").alias("accessible"),
                  F.to_timestamp("v.ta").alias("gps_ts"),
                  F.col("v.py").alias("lat"), F.col("v.px").alias("lon"),
                  F.col("p").isNull().alias("_bad_payload")))
    dq = (F.when(F.col("_bad_payload"), "payload_invalido")
          .when(F.col("line_code").isNull(), "line_code_nulo")
          .when(F.col("vehicle_id").isNull(), "sem_veiculos_ou_veiculo_nulo")
          .when(F.col("gps_ts").isNull(), "gps_ts_invalido")
          .when(~_valid_coords(F.col("lat"), F.col("lon")), "coordenada_fora_de_sp"))
    return (df.withColumn("dq_error", dq).drop("_bad_payload")
            # chave de deduplicação: o mesmo GPS do mesmo ônibus aparece em várias consultas
            .withColumn("dedup_key", F.coalesce(
                F.concat_ws("|", "line_code", "vehicle_id", F.col("gps_ts").cast("string")), F.col("event_id"))))


def local_hhmm_to_utc(base_utc_col, hhmm_col):
    """A SPTrans devolve a previsão só como 'HH:mm' (hora de SP). Monta a data
    completa a partir do horário da consulta e trata a virada da meia-noite."""
    base_local = F.from_utc_timestamp(base_utc_col, SP_TZ)
    cand = F.to_timestamp(F.concat_ws(" ", F.date_format(base_local, "yyyy-MM-dd"), hhmm_col), "yyyy-MM-dd HH:mm")
    fixed = F.when(cand < base_local - F.expr("INTERVAL 6 HOURS"), cand + F.expr("INTERVAL 1 DAY")).otherwise(cand)
    return F.to_utc_timestamp(fixed, SP_TZ)


def explode_predictions(env_df: DataFrame) -> DataFrame:
    p = F.from_json("payload", PREDICTIONS_PAYLOAD)
    df = (env_df.withColumn("p", p)
          .withColumn("s", F.explode_outer("p.ps"))
          .withColumn("v", F.explode_outer("s.vs"))
          .select("event_id", "raw", F.col("fetched_ts").alias("observed_ts"),
                  F.col("key").cast("long").alias("line_code"),
                  F.col("s.cp").alias("stop_id"), F.col("s.np").alias("stop_name"),
                  F.col("v.p").alias("vehicle_id"), F.col("v.t").alias("t_hhmm"),
                  F.col("v.py").alias("vehicle_lat"), F.col("v.px").alias("vehicle_lon"),
                  F.col("p").isNull().alias("_bad_payload"))
          .withColumn("predicted_ts", local_hhmm_to_utc(F.col("observed_ts"), F.col("t_hhmm"))))
    dq = (F.when(F.col("_bad_payload"), "payload_invalido")
          .when(F.col("stop_id").isNull() | F.col("vehicle_id").isNull(), "sem_previsao")
          .when(F.col("predicted_ts").isNull(), "previsao_invalida"))
    return (df.withColumn("dq_error", dq).drop("_bad_payload", "t_hhmm")
            .withColumn("dedup_key", F.coalesce(
                F.concat_ws("|", "line_code", "stop_id", "vehicle_id", F.col("predicted_ts").cast("string"),
                            F.date_format("observed_ts", "yyyy-MM-dd HH:mm")), F.col("event_id"))))


def explode_weather(env_df: DataFrame) -> DataFrame:
    p = F.from_json("payload", WEATHER_PAYLOAD)
    df = (env_df.withColumn("p", p)
          .select("event_id", "raw", "fetched_ts",
                  F.col("p.point_name").alias("point_name"),
                  F.to_utc_timestamp(F.to_timestamp("p.current.time"), SP_TZ).alias("obs_ts"),
                  F.col("p.current.temperature_2m").alias("temperature_c"),
                  F.col("p.current.precipitation").alias("precipitation_mm"),
                  F.col("p.current.rain").alias("rain_mm"),
                  F.col("p.current.weather_code").alias("weather_code"),
                  F.col("p.current.cloud_cover").alias("cloud_cover_pct"),
                  F.col("p.current.wind_speed_10m").alias("wind_kmh"),
                  F.col("p").isNull().alias("_bad_payload")))
    dq = (F.when(F.col("_bad_payload"), "payload_invalido")
          .when(F.col("obs_ts").isNull(), "obs_ts_invalido"))
    return (df.withColumn("dq_error", dq).drop("_bad_payload")
            .withColumn("dedup_key", F.coalesce(
                F.concat_ws("|", "point_name", F.col("obs_ts").cast("string")), F.col("event_id"))))


def detect_stop_arrivals(pings: DataFrame, stops: DataFrame, radius_m: float) -> DataFrame:
    """Rótulo (gabarito): quando o ônibus REALMENTE passou na parada.
    Cada ping de GPS é cruzado com as paradas da mesma linha. Pings perto da parada
    (<= radius_m) do mesmo ônibus, sem intervalo > 4 min, formam uma 'visita'
    (session window). Chegada = horário do ping mais próximo da parada.
    """
    s = stops.select(F.col("cl").alias("s_line"), F.col("cp").alias("stop_id"), F.col("np").alias("stop_name"),
                     F.col("py").alias("s_lat"), F.col("px").alias("s_lon"), "in_corridor")
    near = (pings.join(F.broadcast(s), pings.line_code == s.s_line)
            .withColumn("dist_m", haversine_expr(F.col("lat"), F.col("lon"), F.col("s_lat"), F.col("s_lon")))
            .where(F.col("dist_m") <= radius_m))
    return (near.withWatermark("gps_ts", "10 minutes")
            .groupBy("line_code", "vehicle_id", "stop_id", "stop_name", "in_corridor",
                     F.session_window("gps_ts", "4 minutes"))
            .agg(F.min_by("gps_ts", "dist_m").alias("arrival_ts"),
                 F.min("dist_m").alias("min_dist_m"),
                 F.count("*").alias("n_pings"))
            .drop("session_window")
            .withColumn("dt", F.date_format(F.from_utc_timestamp("arrival_ts", SP_TZ), "yyyy-MM-dd")))


def join_predictions_with_arrivals(preds: DataFrame, arrivals: DataFrame) -> DataFrame:
    """Join de rótulo atrasado: a previsão chega AGORA, a chegada real só minutos
    depois. O Spark guarda as previsões em estado até a chegada aparecer (até 90 min).

    A condição do JOIN só usa colunas com watermark (observed_ts e arrival_ts), para o Spark
    conseguir calcular quando apagar previsões velhas da memória. A regra "chegada perto do
    horário PREVISTO" usa predicted_ts (sem watermark), então vira um FILTRO DEPOIS do join.
    Como o join é inner, o resultado é o mesmo, e a limpeza de memória continua funcionando."""
    p = preds.withWatermark("observed_ts", "2 hours").alias("p")
    a = (arrivals.withWatermark("arrival_ts", "2 hours")
         .select(F.col("line_code").alias("a_line"), F.col("vehicle_id").alias("a_vehicle"),
                 F.col("stop_id").alias("a_stop"), "arrival_ts", "in_corridor", "min_dist_m").alias("a"))
    cond = ((F.col("p.line_code") == F.col("a.a_line")) & (F.col("p.vehicle_id") == F.col("a.a_vehicle"))
            & (F.col("p.stop_id") == F.col("a.a_stop"))
            & (F.col("a.arrival_ts") >= F.col("p.observed_ts"))
            & (F.col("a.arrival_ts") <= F.col("p.observed_ts") + F.expr("INTERVAL 90 MINUTES")))
    near_predicted = (
        (F.col("arrival_ts") >= F.col("predicted_ts") - F.expr(f"INTERVAL {MATCH_BEFORE_PREDICTED}"))
        & (F.col("arrival_ts") <= F.col("predicted_ts") + F.expr(f"INTERVAL {MATCH_AFTER_PREDICTED}")))
    return (p.join(a, cond, "inner")
            .select("p.line_code", "p.vehicle_id", "p.stop_id", "p.stop_name", "p.observed_ts", "p.predicted_ts",
                    "a.arrival_ts", "a.in_corridor", "a.min_dist_m")
            .where(near_predicted)
            .withColumn("horizon_s", F.unix_timestamp("arrival_ts") - F.unix_timestamp("observed_ts"))
            .withColumn("official_error_s", F.unix_timestamp("predicted_ts") - F.unix_timestamp("arrival_ts"))
            .withColumn("dt", F.date_format(F.from_utc_timestamp("arrival_ts", SP_TZ), "yyyy-MM-dd")))
