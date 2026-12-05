# Imagem única para produtores e ferramentas (discover, baseline, check, testes)
FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY common ./common
COPY producers ./producers
COPY scripts ./scripts
COPY tests ./tests
COPY config ./config
