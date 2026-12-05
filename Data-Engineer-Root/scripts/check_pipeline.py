"""Raio-X rápido: quantas linhas tem em cada camada (pra saber se está fluindo)."""
import os

import pandas as pd
import pyarrow.parquet as pq

DATA = os.getenv("DATA_DIR", "/data")
TABLES = ["bronze/raw", "silver/positions", "silver/predictions", "silver/weather", "silver/stop_arrivals",
          "gold/prediction_vs_actual", "gold/segment_travel_times", "dead_letter/positions",
          "dead_letter/predictions", "dead_letter/weather"]


def main():
    print(f"{'tabela':32} {'linhas':>10}  último arquivo")
    for t in TABLES:
        p = os.path.join(DATA, t)
        files = [os.path.join(r, f) for r, _, fs in os.walk(p) for f in fs if f.endswith(".parquet")] if os.path.exists(p) else []
        if not files:
            print(f"{t:32} {'-':>10}  (vazio)")
            continue
        files.sort(key=os.path.getmtime)
        n = sum(pq.ParquetFile(f).metadata.num_rows for f in files)
        newest = files[-1]
        extra = ""
        print(f"{t:32} {n:>10}  {pd.Timestamp(os.path.getmtime(newest), unit='s')} UTC{extra}")


if __name__ == "__main__":
    main()
