import json
import os

from confluent_kafka import Consumer
from dotenv import load_dotenv


load_dotenv()

TOPIC_NAME = "clima-eventos"

KAFKA_CONFIG = {
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
    "security.protocol": "SASL_SSL",
    "sasl.mechanism": os.getenv("KAFKA_SASL_MECHANISM"),
    "sasl.username": os.getenv("KAFKA_SASL_USERNAME"),
    "sasl.password": os.getenv("KAFKA_SASL_PASSWORD"),
    "ssl.ca.location": os.getenv("KAFKA_CA_LOCATION"),
}

GROUP_ID = "clima-consumer-group"

consumer = Consumer({
    **KAFKA_CONFIG,
    "group.id": GROUP_ID,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
})
consumer.subscribe([TOPIC_NAME])


def main() -> None:
    print(f"Consumer iniciado. Escutando o tópico '{TOPIC_NAME}'...")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue

            if msg.error():
                print(f"Erro no consumer: {msg.error()}")
                continue

            try:
                evento = json.loads(msg.value().decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as erro:
                print(f"Mensagem inválida ignorada: {type(erro).__name__}")
                consumer.commit(message=msg, asynchronous=False)
                continue

            print(f"Evento recebido: {evento}")
            consumer.commit(message=msg, asynchronous=False)

    except KeyboardInterrupt:
        print("\nEncerrando consumer...")

    finally:
        consumer.close()


if __name__ == "__main__":
    main()
