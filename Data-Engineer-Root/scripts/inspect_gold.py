# Olha DENTRO do gold (previsao da SPTrans x chegada real) para ver se o erro faz sentido.
# So le arquivos Parquet e imprime na tela. NAO grava nada.
# Uso: docker compose run --rm tools python scripts/inspect_gold.py
import os

import pandas as pd
import pyarrow.dataset as ds

DATA = os.getenv("DATA_DIR", "/data")
SP = "America/Sao_Paulo"


def load_gold():
    path = os.path.join(DATA, "gold", "prediction_vs_actual")
    if not os.path.isdir(path):
        return None
    d = ds.dataset(path, format="parquet", partitioning="hive")
    if not list(d.files):
        return None
    return d.to_table().to_pandas()


def local(series):
    return pd.to_datetime(series, utc=True).dt.tz_convert(SP).dt.strftime("%d/%m %H:%M:%S")


def by_horizon(df):
    """Erro por faixa de antecedencia. Se so as faixas longas tem erro enorme, o problema e o casamento, nao a SPTrans."""
    bins = [0, 5, 10, 20, 40, 91]
    labels = ["0-5 min", "5-10 min", "10-20 min", "20-40 min", "40-90 min"]
    faixa = pd.cut(df["horizon_s"] / 60.0, bins=bins, labels=labels, right=False)
    g = df.assign(faixa=faixa, erro_min=df["official_error_s"] / 60.0).groupby("faixa", observed=True)
    out = g["erro_min"].agg(pares="count", mediana="median", abs_medio=lambda s: s.abs().mean())
    return out.round(2)


def multi_match(df):
    """Previsoes que casaram com MAIS DE UMA chegada (o mesmo onibus passando 2x na mesma parada)."""
    keys = ["line_code", "vehicle_id", "stop_id", "observed_ts", "predicted_ts"]
    n = df.groupby(keys).size()
    return int((n > 1).sum()), int(len(n))


def main():
    df = load_gold()
    if df is None or df.empty:
        print("gold ainda sem arquivos")
        return
    df["erro_min"] = df["official_error_s"] / 60.0
    df["antec_min"] = df["horizon_s"] / 60.0
    print("pares:", len(df), "| linhas (cl):", df["line_code"].nunique(), "| paradas:", df["stop_id"].nunique())

    print("\n=== ERRO POR ANTECEDENCIA (min; negativo = previu ANTES do real) ===")
    print(by_horizon(df).to_string())

    mm, total = multi_match(df)
    print("\n=== PREVISOES COM MAIS DE UMA CHEGADA ===")
    print("%d de %d previsoes casaram com 2 ou mais chegadas" % (mm, total))

    curto = df[df["antec_min"] <= 30]
    print("\n=== SO PREVISOES COM ATE 30 MIN DE ANTECEDENCIA ===")
    if curto.empty:
        print("nenhuma")
    else:
        print("pares: %d | mediana: %.2f | erro absoluto medio: %.2f | p90 do erro absoluto: %.2f" % (
            len(curto), curto["erro_min"].median(), curto["erro_min"].abs().mean(), curto["erro_min"].abs().quantile(0.9)))

    print("\n=== 8 PIORES PARES (horario de Sao Paulo) ===")
    worst = df.reindex(df["erro_min"].abs().sort_values(ascending=False).index).head(8)
    view = pd.DataFrame({
        "linha": worst["line_code"], "onibus": worst["vehicle_id"], "parada": worst["stop_id"],
        "previsao_feita": local(worst["observed_ts"]), "previu_chegar": local(worst["predicted_ts"]),
        "chegou_de_fato": local(worst["arrival_ts"]), "erro_min": worst["erro_min"].round(1)})
    print(view.to_string(index=False))


if __name__ == "__main__":
    main()
