"""Imitación de la biblioteca kafka-python 3.0.13. En la web no puede haber un servidor de Kafka: el de `_servidor.py` guarda los mensajes en memoria."""
from kafka.admin import KafkaAdminClient
from kafka.consumer import KafkaConsumer
from kafka.producer import KafkaProducer
from kafka.structs import OffsetAndMetadata, TopicPartition

__version__ = "3.0.13"
__all__ = ["KafkaAdminClient", "KafkaConsumer", "KafkaProducer", "TopicPartition", "OffsetAndMetadata"]
