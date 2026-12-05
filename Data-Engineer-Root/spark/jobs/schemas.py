"""Schemas (formato esperado) de cada evento. Ler JSON com schema fixo é mais
rápido e seguro que deixar o Spark 'adivinhar'."""
from pyspark.sql.types import (ArrayType, BooleanType, DoubleType, IntegerType, LongType,
                               StringType, StructField, StructType, TimestampType)

# Envelope comum. payload fica como STRING e é lido depois com o schema de cada fonte.
ENVELOPE = StructType([
    StructField("event_id", StringType()),
    StructField("source", StringType()),
    StructField("entity", StringType()),
    StructField("key", StringType()),
    StructField("fetched_at", StringType()),
    StructField("schema_version", IntegerType()),
    StructField("payload", StringType()),
])

_VEHICLE = StructType([
    StructField("p", StringType()),    # prefixo do ônibus (id do veículo)
    StructField("a", BooleanType()),   # acessível
    StructField("ta", StringType()),   # horário do GPS (UTC, ISO)
    StructField("py", DoubleType()),   # latitude
    StructField("px", DoubleType()),   # longitude
])

POSITIONS_PAYLOAD = StructType([
    StructField("hr", StringType()),
    StructField("vs", ArrayType(_VEHICLE)),
])

_PRED_VEHICLE = StructType(_VEHICLE.fields + [StructField("t", StringType())])  # t = previsão HH:mm (hora local)

PREDICTIONS_PAYLOAD = StructType([
    StructField("hr", StringType()),
    StructField("ps", ArrayType(StructType([
        StructField("cp", LongType()),
        StructField("np", StringType()),
        StructField("py", DoubleType()),
        StructField("px", DoubleType()),
        StructField("vs", ArrayType(_PRED_VEHICLE)),
    ]))),
])

WEATHER_PAYLOAD = StructType([
    StructField("point_name", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("current", StructType([
        StructField("time", StringType()),
        StructField("temperature_2m", DoubleType()),
        StructField("precipitation", DoubleType()),
        StructField("rain", DoubleType()),
        StructField("weather_code", IntegerType()),
        StructField("cloud_cover", DoubleType()),
        StructField("wind_speed_10m", DoubleType()),
    ])),
])

STOPS = StructType([
    StructField("cl", LongType()), StructField("cp", LongType()), StructField("np", StringType()),
    StructField("ed", StringType()), StructField("py", DoubleType()), StructField("px", DoubleType()),
    StructField("in_corridor", BooleanType()), StructField("in_region", BooleanType()),
])

# Schemas das tabelas silver (o Spark exige schema pra ler arquivo em streaming)
SILVER_POSITIONS = StructType([
    StructField("event_id", StringType()), StructField("fetched_ts", TimestampType()),
    StructField("line_code", LongType()), StructField("vehicle_id", StringType()),
    StructField("accessible", BooleanType()), StructField("gps_ts", TimestampType()),
    StructField("lat", DoubleType()), StructField("lon", DoubleType()),
    StructField("dt", StringType()),
])

SILVER_PREDICTIONS = StructType([
    StructField("event_id", StringType()), StructField("observed_ts", TimestampType()),
    StructField("line_code", LongType()), StructField("stop_id", LongType()),
    StructField("stop_name", StringType()), StructField("vehicle_id", StringType()),
    StructField("predicted_ts", TimestampType()), StructField("vehicle_lat", DoubleType()),
    StructField("vehicle_lon", DoubleType()), StructField("dt", StringType()),
])

SILVER_ARRIVALS = StructType([
    StructField("line_code", LongType()), StructField("vehicle_id", StringType()),
    StructField("stop_id", LongType()), StructField("stop_name", StringType()),
    StructField("in_corridor", BooleanType()), StructField("arrival_ts", TimestampType()),
    StructField("min_dist_m", DoubleType()), StructField("n_pings", LongType()),
    StructField("dt", StringType()),
])
