# Resumo do que o Spark gravou em data/ (bronze, silver, gold e dead_letter).
# So le arquivos Parquet e imprime na tela. NAO grava nada.
# Uso: docker compose run --rm tools python scripts/inspect_lake.py
import os
from datetime import datetime, timezone

import pyarrow.compute as pc
import pyarrow.dataset as ds

DATA = os.getenv("DATA_DIR", "/data")


def open_ds(*parts):
    path = os.path.join(DATA, *parts)
    if not os.path.isdir(path):
        return None
    try:
        d = ds.dataset(path, format="parquet", partitioning="hive")
    except Exception:
        return None
    return d if list(d.files) else None


def size_mb(d):
    return sum(os.path.getsize(f) for f in d.files) / 1024 / 1024


def age_min(d, col, filt=None):
    """Quantos minutos tem o dado MAIS RECENTE da coluna (mede o atraso do Spark)."""
    if col not in d.schema.names:
        return None
    t = d.to_table(columns=[col], filter=filt)
    if t.num_rows == 0:
        return None
    m = pc.max(t[col]).as_py()
    if m.tzinfo is None:
        m = m.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - m).total_seconds() / 60


def fmt_age(v):
    return "sem dados" if v is None else "%.1f min atras" % v


def show_table(title, d, ts_col=None):
    if d is None:
        print("%-28s ainda nao existe" % title)
        return
    line = "%-28s linhas: %-10d arquivos: %-6d MB: %-8.1f" % (title, d.count_rows(), len(d.files), size_mb(d))
    if ts_col:
        line += " | mais recente: " + fmt_age(age_min(d, ts_col))
    print(line)


def main():
    print("=== BRONZE (copia fiel do Kafka) ===")
    b = open_ds("bronze", "raw")
    if b is None:
        print("bronze ainda nao existe")
    else:
        for topic in ("sptrans.positions.raw", "sptrans.predictions.raw", "weather.current.raw"):
            f = ds.field("topic") == topic
            n = b.count_rows(filter=f)
            print("%-28s linhas: %-10d | mais recente: %s" % (topic, n, fmt_age(age_min(b, "kafka_ts", f))))

    print("\n=== SILVER ===")
    show_table("positions", open_ds("silver", "positions"), "fetched_ts")
    show_table("predictions", open_ds("silver", "predictions"), "observed_ts")
    show_table("weather", open_ds("silver", "weather"), "obs_ts")
    show_table("stop_arrivals", open_ds("silver", "stop_arrivals"), "arrival_ts")

    print("\n=== DEAD LETTER (linhas descartadas, com o motivo) ===")
    for name in ("positions", "predictions", "weather"):
        d = open_ds("dead_letter", name)
        if d is None:
            print("%-14s vazio" % name)
            continue
        t = d.to_table(columns=["dq_error"])
        counts = {r["values"]: r["counts"] for r in pc.value_counts(t["dq_error"]).to_pylist()}
        print("%-14s %d linhas: %s" % (name, t.num_rows, counts))

    print("\n=== GOLD (previsao da SPTrans x chegada real) ===")
    g = open_ds("gold", "prediction_vs_actual")
    if g is None:
        print("gold ainda sem arquivos")
        return
    df = g.to_table(columns=["line_code", "horizon_s", "official_error_s", "in_corridor"]).to_pandas()
    err = df["official_error_s"] / 60.0
    print("pares previsao x chegada:", len(df), "| linhas diferentes:", df["line_code"].nunique())
    print("erro da previsao oficial (min, positivo = previu DEPOIS do real):")
    print("   mediana: %.2f | media: %.2f | erro absoluto medio: %.2f | p90 do erro absoluto: %.2f" % (
        err.median(), err.mean(), err.abs().mean(), err.abs().quantile(0.9)))
    print("antecedencia da previsao (min): mediana %.1f | maxima %.1f" % (
        (df["horizon_s"] / 60).median(), (df["horizon_s"] / 60).max()))
    print("pares por line_code:", df["line_code"].value_counts().to_dict())


if __name__ == "__main__":
    main()
