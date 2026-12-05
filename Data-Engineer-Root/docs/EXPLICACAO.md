# Explicação técnica do projeto (pra entender o que acontece por baixo)

## 1. O fluxo em uma frase

As **APIs** são consultadas de tempos em tempos → cada resposta vira um **evento** no **Kafka** → o **Spark**
lê esses eventos sem parar e vai limpando em camadas (**bronze → silver → gold**) → no fim tem Parquet limpo
pronto pra ir pra AWS e pra treinar o modelo.

---

## 2. Docker: o que ele realmente faz

**Problema que resolve:** "na minha máquina funciona". Kafka precisa de Java numa versão, Spark de outra,
Python de outra... instalar tudo no Windows é um inferno.

**O que ele é, de verdade:** um **contêiner** é um processo Linux rodando isolado, com o próprio sistema
de arquivos (a **imagem**). Não é uma máquina virtual inteira: ele divide o kernel com o Linux do WSL2
(que o Docker Desktop roda escondido no seu Windows). Por isso sobe em segundos.

| Termo | Analogia | No projeto |
|---|---|---|
| **Imagem** | a "receita congelada" (SO + programas) | `apache/kafka`, `spark`, e a nossa `eta-sp-pipeline` (feita pelo `Dockerfile`) |
| **Contêiner** | a receita "rodando" | `kafka`, `producer-positions`, `spark-streaming`... |
| **Dockerfile** | passo a passo pra montar a imagem | parte de um Python 3.12 e instala `requirements.txt` |
| **Volume / bind mount** | pasta compartilhada entre contêiner e seu PC | `./data:/data` → o que o Spark grava em `/data` aparece em `Data-Engineer-root\data` |
| **Rede** | os contêineres se enxergam pelo nome | o produtor acha o Kafka em `kafka:29092` |
| **docker compose** | o "maestro" que sobe vários contêineres juntos | `docker-compose.yml` |

Detalhes do nosso `docker-compose.yml` que valem a pena:
- `mem_limit`: teto de RAM por serviço (pensado nos seus 8 GB: Kafka 900 MB, Spark 2 GB, produtores 160 MB).
- `depends_on` + `healthcheck`: o produtor só sobe depois que o Kafka respondeu e os tópicos foram criados.
- `profiles`: `tools`, `batch` e `ui` não sobem sozinhos; você liga quando quiser.
- `restart: unless-stopped`: caiu (ex.: internet piscou), o Docker reinicia.
- `.wslconfig`: limita o WSL2 inteiro a 5 GB, senão ele come a RAM e o Windows trava.

---

## 3. Kafka: a fila de eventos

Pensa num **caderno de registros que nunca apaga a página** (durante 72 h, no nosso caso).
- **Tópico** = um caderno por assunto: `sptrans.positions.raw`, `sptrans.predictions.raw`, `weather.current.raw`.
- **Produtor** escreve no fim; **consumidor** (Spark) lê no seu ritmo e anota até onde leu (**offset**).
- **Partições** (3 por tópico) = o caderno dividido em 3 pra ler em paralelo. A **chave** (código da linha)
  garante que a mesma linha cai sempre na mesma partição, em ordem.

**Por que não mandar direto da API pro Spark?** Porque o Kafka **desacopla**: se o Spark cair, os eventos
ficam guardados e ele continua de onde parou; dá pra **reprocessar** do zero; e dá pra ter vários
consumidores (amanhã a API de ETA lê o mesmo tópico).

**KRaft**: o Kafka antigo precisava de outro serviço (Zookeeper) pra se coordenar. Hoje ele se coordena
sozinho (`PROCESS_ROLES: broker,controller`) — um contêiner a menos, menos RAM.

**Listeners (a parte que mais confunde):** o Kafka "se apresenta" com um endereço. Pra quem está **dentro**
do Docker é `kafka:29092`; pra quem está no **Windows** é `localhost:9092`. Por isso existem dois.

---

## 4. Produtores (Python) — "polling que vira streaming"

A SPTrans não empurra dados; a gente pergunta. A cada **30 s** (posições) e **60 s** (previsões), pra cada
linha escolhida, o produtor chama a API e publica **1 evento** com o envelope:

```
{ event_id, source, entity, key (código da linha), fetched_at, schema_version, payload (resposta crua) }
```

- **`event_id` determinístico** = hash da resposta. Se a API devolver a mesma coisa duas vezes, o id é igual.
- **Autenticação da SPTrans é por cookie**: `POST /Login/Autenticar?token=...` → `true` → as próximas
  chamadas usam o cookie da sessão. O cliente reautentica a cada 30 min ou se vier 401.
- Uma linha com erro não derruba as outras; erros de rede têm retry com espera crescente.
- `acks=all` + idempotência: o Kafka só confirma quando gravou, e não duplica em reenvio.

---

## 5. Spark Structured Streaming — as camadas

**Ideia central:** o Spark trata o stream como uma **tabela que não para de crescer**. Você escreve a
transformação como se fosse um DataFrame normal, e ele roda em **micro-lotes** (a cada 30 s, 60 s...),
processando só o que chegou de novo. O **checkpoint** (`data/_checkpoints`) é a memória dele: offsets lidos e
estado; se reiniciar, continua de onde parou. **Não apague os checkpoints** a não ser que queira reprocessar tudo.

| Query | De → Para | O que faz |
|---|---|---|
| `bronze_raw` | Kafka → `bronze/raw` | guarda o evento **exatamente como chegou** (auditoria/reprocesso) |
| `silver_positions` | Kafka → `silver/positions` | explode 1 evento em 1 linha por ônibus, valida coordenada, **dedup** |
| `silver_predictions` | Kafka → `silver/predictions` | 1 linha por ônibus × parada; converte "HH:mm" em timestamp (com virada de meia-noite) |
| `silver_weather` | Kafka → `silver/weather` | clima tipado |
| `silver_arrivals` | `silver/positions` → `silver/stop_arrivals` | **descobre a chegada real** (o rótulo) |
| `gold_pred_vs_actual` | previsões + chegadas → `gold/prediction_vs_actual` | **join de rótulo atrasado** |
| `gold_batch.py` (lote) | silver → `gold/segment_travel_times` | tabela de treino |

Conceitos que aparecem no código:

- **Watermark** = "até quando eu espero atrasados". `withWatermark("gps_ts", "10 minutes")`: eventos com mais
  de 10 min de atraso em relação ao mais novo são descartados, e o Spark pode **limpar o estado** antigo.
  Sem isso a memória cresceria pra sempre.
- **Dedup** (`dropDuplicatesWithinWatermark`): o mesmo GPS aparece em várias consultas quando o ônibus
  não atualizou; a chave `linha|ônibus|horário do GPS` elimina.
- **Dead-letter** (`data/dead_letter/...`): linha que não passou na validação **não some calada**; vai pra lá
  com o motivo (`dq_error`). É o seu "lixo auditável".
- **Como sai a chegada real:** cada GPS é comparado com as paradas da linha; se está a ≤ 120 m, conta como
  "perto". Os pings do mesmo ônibus perto da mesma parada, sem intervalo > 4 min, formam uma **session window**
  (uma "visita"). Chegada = horário do ping **mais perto** da parada.
- **Join de rótulo atrasado:** a previsão ("chega 18:35") nasce agora; a verdade só aparece minutos depois.
  O Spark guarda as previsões em **estado** e, quando a chegada aparece (até 90 min depois), junta as duas e
  calcula `official_error_s = previsto − real`.
- **Por que a gold de treino é em lote?** Tempo de trecho = chegada nesta parada − chegada na anterior
  (`lag` em janela ordenada). Streaming não suporta isso. Padrão de mercado: **ingere em streaming, gera
  features em lote** — e esse lote é justamente o que o Airflow vai agendar.

**Comparando com Databricks (que você já usou):** é o mesmo Spark e a mesma API `readStream/writeStream`.
Lá o Delta Lake e os Jobs cuidam de tabela, checkpoint e agendamento; aqui é Parquet em pasta e
`docker compose`. Se um dia levar pro Databricks, `transforms.py` vai praticamente igual.

---

## 6. Airflow e DAG (pra próxima fase)

**DAG** = *Directed Acyclic Graph*: um **fluxograma de tarefas com setas que não voltam**. "Directed": tem
direção (A → B). "Acyclic": não tem loop (B nunca volta pra A). É exatamente o que você montava nos
**Jobs do Databricks** (task 1 → task 2 → task 3), só que escrito em Python.

```python
# Exemplo de como vai ficar (ainda não está no projeto)
with DAG("eta_gold_diario", schedule="0 3 * * *", start_date=datetime(2026, 12, 1), catchup=False):
    gold   = BashOperator(task_id="gold_batch", bash_command="docker compose --profile batch run --rm spark-batch")
    report = BashOperator(task_id="baseline",   bash_command="docker compose --profile tools run --rm tools python scripts/baseline.py")
    upload = BashOperator(task_id="upload_s3",  bash_command="...")  # sua parte da AWS
    gold >> report >> upload        # o ">>" é a seta do fluxograma
```

Peças do Airflow: **Scheduler** (vê o horário e dispara), **Executor/Workers** (rodam as tarefas),
**Webserver** (a tela pra ver verde/vermelho, logs, re-executar) e um **banco** que guarda o histórico.

**Ponto importante:** Airflow **não roda o streaming**. O streaming fica ligado 24 h sozinho. O Airflow
cuida do que é **periódico**: gold em lote, relatório, upload pra S3, retreino do modelo, checagem de qualidade.

---

## 7. O que ficou pronto, o que NÃO fiz e os problemas

### Pronto
- Docker Compose econômico (Kafka KRaft, Kafka UI opcional, produtores, Spark streaming, Spark lote, tools).
- Descoberta de linhas/paradas da região + flag de corredor (Expresso Tiradentes).
- 3 produtores (posições, previsões, clima) com envelope, `event_id` determinístico, retries.
- Spark: bronze, 3 silvers com dedup + dead-letter, chegadas reais, gold previsão × real (streaming) e gold de trechos (lote).
- Baseline v0 (erro da SPTrans) e v1 (média histórica) → `reports/baseline_report.md`.
- 15 testes automatizados (envelope, geo, produtores, cliente SPTrans, descoberta, baseline).

### O que NÃO consegui fazer / testar (sendo honesto)
1. **Não rodei contra a API real nem subi o Docker** — meu ambiente não tem acesso à SPTrans nem Docker.
   Os testes usam respostas falsas no formato da documentação.
2. **O código Spark não foi executado** (não tinha Spark no meu ambiente). Revisei, mas o primeiro `up` pode
   dar algum erro bobo — me manda o log que a gente corrige.
3. **"Velocidade nas vias" da SPTrans ficou de fora:** esse endpoint devolve arquivo de mapa (KMZ), não JSON.
   No lugar, o trânsito sai da **velocidade dos próprios ônibus** em cada trecho (`speed_kmh` na gold).
4. **Feriados ainda não entram** (próxima fase).
5. **Modelo LightGBM, API, ntfy e Airflow:** fora desta entrega, como combinado.

### Problemas/decisões que valem você saber
- **Polling de 30 s vs. ônibus andando:** a 30 km/h o ônibus anda ~250 m entre dois GPS, então ele pode
  "pular" a parada. Por isso o raio de 120 m e a chegada como "ping mais próximo". Erro esperado: ~±15–30 s.
  `min_dist_m` em `stop_arrivals` mostra a qualidade de cada chegada.
- **Previsão oficial só vem em "HH:mm"** → erro da baseline tem resolução de ~1 min.
- **Formato de alguns campos** (ex.: se o prefixo `p` vem como número ou texto): tratei como texto pra
  aceitar os dois. Se a SPTrans mudar algo, a linha vai pra dead-letter em vez de quebrar.
- **foreachBatch** pode regravar um micro-lote se o Spark cair no meio; a gold de lote e o baseline deduplicam.
- **Imagens Docker:** `spark:3.5.3-scala2.12-java17-python3-ubuntu` e `apache/kafka:3.8.1`. Se alguma tag
  não existir mais no Docker Hub, é só trocar pela mais próxima da mesma versão.
- **Rodar no Windows:** gravar em `./data` passa pela ponte Windows↔WSL e é mais lento. Funciona; se ficar
  pesado, clone o repo dentro do WSL (`\\wsl$\...`).

### Próximos passos sugeridos
1. Rodar, coletar um horário de pico e me mandar o `baseline_report.md` + `docker compose logs spark-streaming`.
2. Você: Load na AWS (S3) com os Parquet de `silver/` e `gold/`.
3. Airflow agendando `gold_batch` → `baseline` → upload.
4. Modelo (média histórica → LightGBM), API "quando chega meu ônibus" e alerta pelo ntfy.
