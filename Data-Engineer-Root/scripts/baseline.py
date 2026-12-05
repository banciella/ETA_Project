"""Primeiro resultado do projeto: o quanto a previsão oficial da SPTrans erra (v0)
e se uma média histórica simples já ganha dela (v1).

Lê:   data/gold/prediction_vs_actual  e  data/gold/segment_travel_times
Gera: reports/baseline_report.md
"""
import os
import sys
from datetime import datetime

import numpy as np
import pandas as pd

DATA = os.getenv("DATA_DIR", "/data")
REPORTS = os.getenv("REPORTS_DIR", "/app/reports")

HORIZON_BINS = [-1, 300, 600, 1200, 1800, 5400]
HORIZON_LABELS = ["0-5 min", "5-10 min", "10-20 min", "20-30 min", "30-90 min"]


def dedupe_predictions(df: pd.DataFrame) -> pd.DataFrame:
    """Cada previsão pode casar com mais de uma chegada; fica a primeira chegada."""
    df = df.sort_values("arrival_ts")
    return df.drop_duplicates(["line_code", "vehicle_id", "stop_id", "observed_ts"], keep="first")


def error_stats(err_s: pd.Series) -> dict:
    a = err_s.abs()
    return {"n": int(len(a)), "MAE_min": round(a.mean() / 60, 2), "mediana_min": round(a.median() / 60, 2),
            "p90_min": round(a.quantile(0.9) / 60, 2),
            "vies_min": round(err_s.mean() / 60, 2)}  # >0 = SPTrans promete mais tarde que a real


def official_report(pva: pd.DataFrame) -> dict:
    pva = dedupe_predictions(pva).copy()
    pva["horizon"] = pd.cut(pva["horizon_s"], HORIZON_BINS, labels=HORIZON_LABELS)
    out = {"geral": error_stats(pva["official_error_s"])}
    out["por_horizonte"] = {str(k): error_stats(g["official_error_s"]) for k, g in pva.groupby("horizon", observed=True)}
    out["por_corredor"] = {("corredor" if k else "fora do corredor"): error_stats(g["official_error_s"])
                           for k, g in pva.groupby(pva["in_corridor"].fillna(False))}
    return out


def historical_mean_model(seg: pd.DataFrame, train_frac: float = 0.7) -> dict:
    """v1: prevê o tempo do trecho pela média histórica do mesmo trecho/hora/chuva,
    caindo para níveis mais gerais quando não há histórico. Split temporal (sem vazamento)."""
    seg = seg.sort_values("from_ts").reset_index(drop=True)
    if len(seg) < 50:
        return {"status": f"poucos dados ({len(seg)} trechos); colete mais antes de avaliar"}
    cut = int(len(seg) * train_frac)
    train, test = seg.iloc[:cut], seg.iloc[cut:].copy()
    levels = [["line_code", "from_stop", "to_stop", "hour_local", "is_raining"],
              ["line_code", "from_stop", "to_stop", "hour_local"],
              ["line_code", "from_stop", "to_stop"]]
    test["pred"] = np.nan
    for keys in levels:
        means = train.groupby(keys)["travel_s"].mean().rename("m").reset_index()
        merged = test[keys].merge(means, on=keys, how="left")["m"].values
        test["pred"] = np.where(test["pred"].isna(), merged, test["pred"])
    test["pred"] = test["pred"].fillna(train["travel_s"].mean())
    naive = train["travel_s"].mean()
    return {"treino": len(train), "teste": len(test),
            "MAE_media_historica_s": round(float((test["pred"] - test["travel_s"]).abs().mean()), 1),
            "MAE_media_global_s": round(float((naive - test["travel_s"]).abs().mean()), 1)}


def rain_effect(seg: pd.DataFrame) -> pd.DataFrame:
    if seg.empty:
        return pd.DataFrame()
    g = seg.groupby(["segment_in_corridor", "is_raining"])["speed_kmh"].agg(["count", "median"]).round(1)
    return g.reset_index()


def to_markdown(official, hist, rain, now=None) -> str:
    now = now or datetime.now().strftime("%Y-%m-%d %H:%M")
    lines = [f"# Relatório de baseline — ETA ônibus SP\n\nGerado em {now}\n",
             "## v0 — Erro da previsão oficial (SPTrans)\n"]
    if official:
        lines.append("| recorte | n | MAE (min) | mediana (min) | p90 (min) | viés (min) |\n|---|---|---|---|---|---|")
        def row(name, s):
            lines.append(f"| {name} | {s['n']} | {s['MAE_min']} | {s['mediana_min']} | {s['p90_min']} | {s['vies_min']} |")
        row("geral", official["geral"])
        for k, s in official["por_horizonte"].items():
            row(f"horizonte {k}", s)
        for k, s in official["por_corredor"].items():
            row(k, s)
        lines.append("\nViés > 0: a SPTrans promete chegada mais tarde do que acontece; < 0: o ônibus atrasa em relação à promessa.\n")
    else:
        lines.append("Sem dados em gold/prediction_vs_actual ainda.\n")
    lines.append("## v1 — Média histórica por trecho (tempo entre paradas)\n")
    lines.append("\n".join(f"- **{k}**: {v}" for k, v in hist.items()) + "\n")
    lines.append("## Velocidade mediana (km/h): corredor × chuva\n")
    if rain.empty:
        lines.append("Sem dados.")
    else:
        lines.append("| " + " | ".join(rain.columns) + " |\n|" + "---|" * len(rain.columns))
        for r in rain.itertuples(index=False):
            lines.append("| " + " | ".join(str(x) for x in r) + " |")
    return "\n".join(lines) + "\n"


def read_parquet_dir(p):
    if not os.path.exists(p) or not any(f.endswith(".parquet") for _, _, fs in os.walk(p) for f in fs):
        return pd.DataFrame()
    return pd.read_parquet(p)


def main():
    pva = read_parquet_dir(os.path.join(DATA, "gold", "prediction_vs_actual"))
    seg = read_parquet_dir(os.path.join(DATA, "gold", "segment_travel_times"))
    official = official_report(pva) if not pva.empty else None
    hist = historical_mean_model(seg) if not seg.empty else {"status": "rode o gold_batch antes"}
    md = to_markdown(official, hist, rain_effect(seg))
    os.makedirs(REPORTS, exist_ok=True)
    out = os.path.join(REPORTS, "baseline_report.md")
    with open(out, "w", encoding="utf-8") as f:
        f.write(md)
    print(md)
    print("salvo em", out)


if __name__ == "__main__":
    sys.exit(main())
