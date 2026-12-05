# ETA de ônibus em tempo real — São Paulo (Sacomã / Ipiranga)

Pipeline de **engenharia de dados em streaming** para estimar quando o ônibus chega até você
e quando você chega no destino, considerando **clima, horário, trânsito e corredor de ônibus**.

```
SPTrans Olho Vivo ──┐ (polling 30s/60s)
Open-Meteo ─────────┤ (polling 15 min)
                    ▼
        Produtores Python ──► Kafka (KRaft) ──► Spark Structured Streaming
                                                   │
                         ┌─────────────────────────┼──────────────────────────┐
                      BRONZE (cru)          SILVER (limpo, dedup)        GOLD
                      data/bronze           positions / predictions /    prediction_vs_actual (streaming)
                                            weather / stop_arrivals      segment_travel_times (lote)
                                                                                  │
                                                                   scripts/baseline.py → reports/
```

Tudo é open source e grátis. Código em inglês, comentários em português.
**Explicação técnica completa (Docker, Kafka, Spark, Airflow/DAG, problemas): [`docs/EXPLICACAO.md`](docs/EXPLICACAO.md).**

## Pré-requisitos (uma vez)

1. Docker Desktop instalado e **aberto** (ícone da baleia parado = pronto).
2. Notebook de 8 GB: copie `wslconfig.example` para `C:\Users\<voce>\.wslconfig`, rode `wsl --shutdown` no PowerShell e abra o Docker de novo.
3. Copie `.env.example` para `.env` e cole o token da SPTrans.

## Rodando (PowerShell, dentro da pasta `Data-Engineer-root`)

| # | O que | Comando |
|---|---|---|
| 1 | Construir a imagem Python | `docker compose build` |
| 2 | Testes (sem internet/Kafka) | `docker compose --profile tools run --rm tools python -m pytest -q tests` |
| 3 | Subir o Kafka e criar tópicos | `docker compose up -d kafka kafka-init` |
| 4 | Descobrir linhas e paradas da região | `docker compose --profile tools run --rm tools python scripts/discover_region.py` |
| 5 | Ligar os produtores | `docker compose up -d producer-positions producer-predictions producer-weather` |
| 6 | Ligar o Spark | `docker compose up -d spark-streaming` |
| 7 | (opcional) Painel do Kafka | `docker compose --profile ui up -d kafka-ui` → http://localhost:8080 |
| 8 | Ver se está fluindo | `docker compose --profile tools run --rm tools` |
| 9 | Gerar a gold de treino (lote) | `docker compose --profile batch run --rm spark-batch` |
| 10 | Relatório de baseline | `docker compose --profile tools run --rm tools python scripts/baseline.py` |

Logs: `docker compose logs -f producer-positions` (ou `spark-streaming`). Spark UI: http://localhost:4040.
Desligar tudo: `docker compose --profile ui down` (os dados em `./data` e no volume do Kafka continuam).

**Quanto tempo coletar:** a silver aparece em ~1 min; `stop_arrivals` e a gold demoram (precisam o ônibus
passar pela parada e o watermark fechar, ~10 min a 2 h). Para o baseline fazer sentido, deixe rodando
**pelo menos um horário de pico (17h–20h)**; para o modelo, semanas com dias de chuva.

## Dados prontos pra você levar pra AWS (Load)

Tudo em Parquet particionado por `dt=AAAA-MM-DD`:

| Pasta | O que é |
|---|---|
| `data/silver/positions` | 1 linha por GPS de ônibus (deduplicado) |
| `data/silver/predictions` | previsão oficial por ônibus × parada × momento |
| `data/silver/weather` | clima a cada 15 min, 2 pontos |
| `data/silver/stop_arrivals` | **chegada real** de cada ônibus em cada parada (o rótulo) |
| `data/gold/prediction_vs_actual` | previsão oficial × chegada real (erro da SPTrans) |
| `data/gold/segment_travel_times` | tempo de trecho entre paradas + clima + horário + corredor (**tabela de treino**) |

## Mudar a região

Edite `config/region.json` (`bbox`, `line_search_terms`, `explicit_lines`, `max_line_codes`) e rode o passo 4
de novo. Depois reinicie produtores e Spark.
