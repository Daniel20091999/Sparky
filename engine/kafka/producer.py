"""KafkaProducer: escribir mensajes."""
import re

from kafka import _servidor as S
from kafka._comun import PRODUCTOR, conecta, sin_simular
from kafka.errors import IllegalStateError
from kafka.structs import RecordMetadata, TopicPartition
from pyspark.errors import NoSimulado


class FutureRecordMetadata:
    """Lo que devuelve send(): el recibo llegará. Aquí ya ha llegado."""
    is_done, exception, retriable = True, None, False
    def __init__(self, r): self.value = r
    def get(self, timeout=None): return self.value
    def succeeded(self): return True
    def failed(self): return False
    def add_callback(self, f, *a, **k): f(*a, self.value, **k); return self
    def add_errback(self, f, *a, **k): return self


FutureRecordMetadata.__module__ = "kafka.producer.future"


def _a_bytes(que, f, v):
    v = f.serialize(None, None, v) if hasattr(f, "serialize") else f(v) if f else v
    if v is not None and not isinstance(v, (bytes, bytearray, memoryview)): raise TypeError(f"Unsupported type for serialized {que}: {type(v)}")
    return None if v is None else bytes(v)


class KafkaProducer:
    def __init__(self, **configs):
        conecta(configs, ValueError, PRODUCTOR)
        if configs.get("transactional_id"): raise NoSimulado("Escribir en Kafka con transacciones")
        self._clave, self._valor, self._cerrado = configs.get("key_serializer"), configs.get("value_serializer"), False

    def send(self, topic, value=None, key=None, headers=None, partition=None, timestamp_ms=None):
        if self._cerrado: raise IllegalStateError("KafkaProducer already closed!")
        if not re.fullmatch(r"[A-Za-z0-9._\-]+", topic): raise ValueError(f'Topic name "{topic}" is illegal, it contains a character other than ASCII alphanumerics, ".", "_" and "-"')
        if value is None and key is None: raise ValueError("Need at least one: key or value")
        k, v = _a_bytes("key", self._clave, key), _a_bytes("value", self._valor, value)
        if topic not in S.TEMAS: S.crear(topic)
        if partition is not None and not 0 <= partition < len(S.TEMAS[topic]): raise ValueError(f"Unrecognized partition {partition} for topic {topic}")
        p, o, t = S.anadir(topic, k, v, partition, headers, timestamp_ms)
        largo = lambda b: -1 if b is None else len(b)
        return FutureRecordMetadata(RecordMetadata(topic, p, TopicPartition(topic, p), o, t, None, largo(k), largo(v), sum(len(a.encode()) + len(b) for a, b in headers) if headers else -1))

    def partitions_for(self, topic):
        if topic not in S.TEMAS: S.crear(topic)
        return set(range(len(S.TEMAS[topic])))

    def bootstrap_connected(self): return not self._cerrado
    def flush(self, timeout=None): ...
    def close(self, timeout=None, null_logger=False): self._cerrado = True
    def __enter__(self): return self
    def __exit__(self, *a): self.close()
    def __getattr__(self, n): sin_simular(self, n)
