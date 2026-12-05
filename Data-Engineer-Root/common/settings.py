"""Configuração central lida de variáveis de ambiente (.env)."""
import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
SPTRANS_TOKEN = os.getenv("SPTRANS_TOKEN", "")
SPTRANS_BASE_URL = os.getenv("SPTRANS_BASE_URL", "https://api.olhovivo.sptrans.com.br/v2.1")

POSITIONS_INTERVAL_S = int(os.getenv("POSITIONS_INTERVAL_S", "30"))
PREDICTIONS_INTERVAL_S = int(os.getenv("PREDICTIONS_INTERVAL_S", "60"))
WEATHER_INTERVAL_S = int(os.getenv("WEATHER_INTERVAL_S", "900"))

DATA_DIR = os.getenv("DATA_DIR", "/data")
CONFIG_DIR = os.getenv("CONFIG_DIR", "/app/config")
REFERENCE_DIR = os.path.join(DATA_DIR, "reference")

TOPIC_POSITIONS = "sptrans.positions.raw"
TOPIC_PREDICTIONS = "sptrans.predictions.raw"
TOPIC_WEATHER = "weather.current.raw"
