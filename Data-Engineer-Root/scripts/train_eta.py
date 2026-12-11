# Etapa E: treina o primeiro modelo de ETA (tempo de cada trecho entre duas paradas).
# Le data/gold/segment_travel_times, compara com a "regua" (mediana historica do trecho)
# e grava o modelo em data/models/ e as metricas em reports/model_metrics.json.
# Uso: docker compose run --rm tools python scripts/train_eta.py
import json
import os

import joblib
import numpy as np
import pandas as pd
import pyarrow.dataset as ds
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.model_selection import KFold

DATA = os.getenv("DATA_DIR", "/data")
REPORTS = os.getenv("REPORTS_DIR", "/app/reports")
MAX_SPEED_KMH = 80      # acima disso e erro de GPS, nao onibus de verdade
MIN_TRAVEL_S = 10       # trecho de menos de 10 s tambem e erro
TEST_SHARE = 0.2        # os 20% MAIS RECENTES viram teste (o modelo nunca ve o futuro)
FEATURES = ["distance_m", "hour_local", "is_peak", "is_raining", "precipitation_mm",
            "temperature_c", "segment_in_corridor", "pair_median_s", "line_code"]


def load():
    path = os.path.join(DATA, "gold", "segment_travel_times")
    return ds.dataset(path, format="parquet", partitioning="hive").to_table().to_pandas()


def clean(df):
    before = len(df)
    df = df[(df["speed_kmh"] <= MAX_SPEED_KMH) & (df["travel_s"] >= MIN_TRAVEL_S)].copy()
    df["pair"] = df["from_stop"].astype(str) + "->" + df["to_stop"].astype(str)
    for c in ("is_peak", "is_raining", "segment_in_corridor"):
        df[c] = df[c].fillna(False).astype(int)
    df["line_code"] = df["line_code"].astype(str)
    print("limpeza: %d -> %d trechos (%d removidos)" % (before, len(df), before - len(df)))
    return df


def split_by_time(df):
    df = df.sort_values("from_ts")
    cut = int(len(df) * (1 - TEST_SHARE))
    return df.iloc[:cut].copy(), df.iloc[cut:].copy()


def pair_medians(train):
    return train.groupby("pair")["travel_s"].median()


def baseline(train, test):
    """Regua: mediana historica do trecho. Trecho nunca visto -> distancia / velocidade mediana."""
    med = pair_medians(train)
    speed = (train["distance_m"] / train["travel_s"]).median()
    return test["pair"].map(med).fillna(test["distance_m"] / speed)


def add_pair_feature(train, test):
    """Mediana do trecho como variavel. No treino e calculada 'fora da dobra' (5 partes),
    senao o modelo veria a propria resposta e pareceria melhor do que e."""
    train = train.copy()
    train["pair_median_s"] = np.nan
    for fit_idx, oof_idx in KFold(5, shuffle=True, random_state=42).split(train):
        med = train.iloc[fit_idx].groupby("pair")["travel_s"].median()
        train.iloc[oof_idx, train.columns.get_loc("pair_median_s")] = train.iloc[oof_idx]["pair"].map(med).values
    test = test.copy()
    test["pair_median_s"] = test["pair"].map(pair_medians(train))
    return train, test


def metrics(y, pred):
    err = np.abs(y - pred)
    return {"mae_s": round(float(err.mean()), 1), "p90_abs_s": round(float(np.quantile(err, 0.9)), 1)}


def main():
    df = clean(load())
    train, test = split_by_time(df)
    print("treino: %d trechos (ate %s) | teste: %d trechos (de %s em diante)" % (
        len(train), train["from_ts"].max(), len(test), test["from_ts"].min()))

    base = metrics(test["travel_s"].values, baseline(train, test).values)

    train, test = add_pair_feature(train, test)
    x_train, x_test = train[FEATURES].copy(), test[FEATURES].copy()
    lines = sorted(train["line_code"].unique())
    for x in (x_train, x_test):
        x["line_code"] = pd.Categorical(x["line_code"], categories=lines).codes
    model = HistGradientBoostingRegressor(loss="absolute_error", max_iter=300, learning_rate=0.05,
                                          categorical_features=[FEATURES.index("line_code")], random_state=42)
    model.fit(x_train, train["travel_s"])
    mod = metrics(test["travel_s"].values, model.predict(x_test))

    gain = (base["mae_s"] - mod["mae_s"]) / base["mae_s"] * 100
    print("\n=== RESULTADO NO TESTE (erro medio do tempo de um trecho) ===")
    print("regua (mediana historica): erro medio %.1f s | p90 %.1f s" % (base["mae_s"], base["p90_abs_s"]))
    print("modelo:                    erro medio %.1f s | p90 %.1f s" % (mod["mae_s"], mod["p90_abs_s"]))
    print("o modelo erra %.1f%% %s que a regua" % (abs(gain), "MENOS" if gain > 0 else "MAIS"))

    os.makedirs(os.path.join(DATA, "models"), exist_ok=True)
    joblib.dump({"model": model, "features": FEATURES, "lines": lines},
                os.path.join(DATA, "models", "eta_segment_model.joblib"))
    os.makedirs(REPORTS, exist_ok=True)
    report = {"train_rows": len(train), "test_rows": len(test), "baseline": base, "model": mod,
              "gain_vs_baseline_pct": round(gain, 1), "features": FEATURES}
    with open(os.path.join(REPORTS, "model_metrics.json"), "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    print("\nmodelo salvo em data/models/eta_segment_model.joblib | metricas em reports/model_metrics.json")


if __name__ == "__main__":
    main()
