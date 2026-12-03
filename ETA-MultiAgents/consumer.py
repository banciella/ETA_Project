```python
import os
import json
import logging
from kafka import KafkaConsumer
from dotenv import load_dotenv

# Carrega as variáveis de ambiente
load_dotenv()

# Configuração de logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("ETA-KafkaConsumer")

# Configurações do Kafka a partir do ambiente ou valores padrão
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "eta-topic")
KAFKA_CONSUMER_GROUP = os.getenv("KAFKA_CONSUMER_GROUP", "eta-bronze-consumer-group")


def create_consumer() -> KafkaConsumer:
    """Cria e retorna uma instância do KafkaConsumer configurada."""
    logger.info(f"Conectando ao Kafka em {KAFKA_BOOTSTRAP_SERVERS}, tópico: {KAFKA_TOPIC}")
    
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id=KAFKA_CONSUMER_GROUP,
        value_deserializer=lambda x: json.loads(x.decode('utf-8')) if x else None
    )
    
    return consumer


def main():
    """Função principal para consumir mensagens do Kafka."""
    try:
        consumer = create_consumer()
        logger.info("Consumer iniciado com sucesso. Aguardando mensagens...")

        for message in consumer:
            # Dados brutos recebidos do Kafka (Camada Bronze: imutabilidade e rastreabilidade)
            record = {
                "topic": message.topic,
                "partition": message.partition,
                "offset": message.offset,
                "timestamp": message.timestamp,
                "timestamp_type": message.timestamp_type,
                "key": message.key,
                "value": message.value
            }
            
            logger.info(f"Mensagem recebida | Tópico: {record['topic']} | Partição: {record['partition']} | Offset: {record['offset']}")
            logger.debug(f"Payload: {record['value']}")

            # Aqui você pode implementar a lógica de persistência imediata (ex: salvar no MinIO) 
            # ou apenas validar o fluxo de consumo para testes locais.

    except KeyboardInterrupt:
        logger.info("Interrupção pelo usuário detectada. Fechando o consumer...")
    except Exception as e:
        logger.error(f"Erro inesperado no Kafka Consumer: {e}")
    finally:
        if 'consumer' in locals():
            consumer.close()
            logger.info("Kafka Consumer fechado com sucesso.")


if __name__ == "__main__":
    main()
```