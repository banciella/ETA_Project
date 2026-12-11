# Olha a tabela de treino (data/gold/segment_travel_times) antes de treinar o modelo.
# So le arquivos Parquet e imprime na tela. NAO grava nada.
# Uso: docker compose run --rm tools python scripts/inspect_segments.py
import os

import pandas as pd
import pyarrow.dataset as ds

DATA = os.getenv("DATA_DIR", "/data")


def main():
    path = os.path.join(DATA, "gold", "segment_travel_times")
    if not os.path.isdir(path):
        print("tabela de treino ainda nao existe")
        return
    df = ds.dataset(path, format="parquet", partitioning="hive").to_table().to_pandas()
    if df.empty:
        print("tabela de treino vazia")
        return
    t = df["travel_s"] / 60.0
    print("trechos:", len(df), "| linhas (cl):", df["line_code"].nunique(),
          "| onibus:", df["vehicle_id"].nunique(), "| pares de paradas:", df.groupby(["from_stop", "to_stop"]).ngroups)
    print("dias:", sorted(df["dt"].astype(str).unique()))
    print("\n=== TEMPO DO TRECHO (min) ===")
    print("mediana: %.2f | media: %.2f | p90: %.2f | max: %.2f" % (t.median(), t.mean(), t.quantile(0.9), t.max()))
    v = df["speed_kmh"]
    print("velocidade (km/h): mediana %.1f | acima de 80 km/h: %d trechos" % (v.median(), int((v > 80).sum())))
    print("distancia (m): mediana %.0f | zero: %d trechos" % (df["distance_m"].median(), int((df["distance_m"] == 0).sum())))
    print("\n=== COBERTURA DAS VARIAVEIS ===")
    print("trechos por hora do dia:", df["hour_local"].value_counts().sort_index().to_dict())
    print("pico:", int(df["is_peak"].sum()), "| fim de semana:", int(df["is_weekend"].sum()),
          "| com chuva:", int(df["is_raining"].sum()), "| sem clima:", int(df["weather_missing"].sum()))
    print("\ntrechos por linha (cl):", df["line_code"].value_counts().to_dict())


if __name__ == "__main__":
    main()
    