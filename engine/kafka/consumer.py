"""KafkaConsumer: leer mensajes, y recordar por dónde va cada grupo."""
from kafka import _servidor as S
from kafka._comun import CONSUMIDOR, conecta, sin_simular
from kafka.errors import IllegalStateError, KafkaConfigurationError, SeQueda
from kafka.structs import ConsumerRecord, OffsetAndMetadata, TopicPartition
from pyspark.errors import NoSimulado

_UNA = ("You must choose only one way to configure your consumer: (1) subscribe to specific topics by name, (2) subscribe to topics matching a regex pattern, (3) assign itself specific topic-partitions.")


class KafkaConsumer:
    def __init__(self, *topics, **configs):
        conecta(configs, KafkaConfigurationError, CONSUMIDOR)
        self._grupo, self._desde, self._solo = configs.get("group_id"), configs.get("auto_offset_reset", "latest"), configs.get("enable_auto_commit", True)
        self._clave, self._valor, self._espera, self._tope = configs.get("key_deserializer"), configs.get("value_deserializer"), configs.get("consumer_timeout_ms", float("inf")), configs.get("max_poll_records", 500)
        self._temas, self._mias, self._pos, self._cerrado, self._listo = None, None, {}, False, False
        if topics: self.subscribe(list(topics))

    # --- que se lee
    def subscribe(self, topics=(), pattern=None, listener=None):
        if self._mias is not None: raise IllegalStateError(_UNA)
        if pattern: raise NoSimulado("KafkaConsumer.subscribe(pattern=...)")
        self._temas, self._pos, self._listo = [topics] if isinstance(topics, str) else list(topics), {}, False

    def assign(self, partitions):
        if self._temas is not None: raise IllegalStateError(_UNA)
        self._mias, self._listo = [TopicPartition(*tp) for tp in partitions], False
        self._pos = {tp: v for tp, v in self._pos.items() if tp in self._mias}

    def unsubscribe(self): self._temas, self._mias, self._pos, self._listo = None, None, {}, False
    def subscription(self): return set(self._temas) if self._temas is not None else None
    def assignment(self): return set(self._mias or []) if self._temas is None else set(self._pos)

    def _prepara(self):
        """La primera vez que se lee, el grupo reparte las particiones y cada una sigue donde se quedó."""
        if self._cerrado: raise IllegalStateError("KafkaConsumer is closed")
        if self._listo: return
        for t in self._temas or []:
            if t not in S.TEMAS: S.crear(t)
        if self._temas and self._grupo:
            if any(c._grupo == self._grupo and set(c._temas or ()) & set(self._temas) for c in S.VIVOS if c is not self): raise NoSimulado("Tener abiertos a la vez dos consumidores del mismo grupo")
            if self not in S.VIVOS: S.VIVOS.append(self)
        if self._grupo: S.GRUPOS.setdefault(self._grupo, {})
        for tp in self._mias if self._mias is not None else [TopicPartition(t, p) for t in sorted(self._temas or []) for p in range(len(S.TEMAS[t]))]: self._pos.setdefault(tp, self._inicio(tp))
        self._listo = True

    def _inicio(self, tp):
        hecho = S.GRUPOS.get(self._grupo, {}).get(tuple(tp)) if self._grupo else None
        return hecho if hecho is not None else 0 if self._desde in ("earliest", "smallest") else self._fin(tp)

    def _fin(self, tp): return len(S.TEMAS[tp[0]][tp[1]])

    # --- leer
    def _registro(self, tp, i):
        r = S.TEMAS[tp.topic][tp.partition][i]
        def abre(f, b): return b if f is None or b is None else f.deserialize(tp.topic, None, b) if hasattr(f, "deserialize") else f(b)
        largo = lambda b: -1 if b is None else len(b)
        return ConsumerRecord(tp.topic, tp.partition, 0, i, r.instante, 0, abre(self._clave, r.clave), abre(self._valor, r.valor), list(r.cabeceras), None, largo(r.clave), largo(r.valor),
                              sum(len(k.encode()) + len(v) for k, v in r.cabeceras) if r.cabeceras else -1)

    def poll(self, timeout_ms=0, max_records=None, update_offsets=True):
        self._prepara()
        sal, quedan = {}, max_records or self._tope
        for tp in self._pos:
            n = min(self._fin(tp) - self._pos[tp], quedan)
            if n <= 0: continue
            sal[tp] = [self._registro(tp, i) for i in range(self._pos[tp], self._pos[tp] + n)]
            self._pos[tp] += n; quedan -= n
        return sal

    def __iter__(self): return self

    def __next__(self):
        if self._cerrado: raise StopIteration
        self._prepara()
        for tp, i in self._pos.items():
            if i < self._fin(tp):
                r = self._registro(tp, i); self._pos[tp] += 1
                return r
        if self._espera == float("inf"):
            raise SeQueda("Ya no quedan mensajes, y este consumidor se queda esperando a que lleguen más: en un Kafka auténtico, el programa no pasaría de aquí. Para que termine, crea el KafkaConsumer con consumer_timeout_ms=1000.")
        raise StopIteration

    # --- por donde va
    def position(self, partition): self._prepara(); return self._pos[self._mia(partition)]

    def _mia(self, tp):
        tp = TopicPartition(*tp)
        assert tp in self._pos, "Unassigned partition"
        return tp

    def seek(self, partition, offset):
        self._prepara()
        assert isinstance(offset, int) and offset >= 0, "Offset must be >= 0"
        self._pos[self._mia(partition)] = offset

    def seek_to_beginning(self, *partitions):
        self._prepara()
        for tp in partitions or self._pos: self._pos[self._mia(tp)] = 0

    def seek_to_end(self, *partitions):
        self._prepara()
        for tp in partitions or self._pos: self._pos[self._mia(tp)] = self._fin(tp)

    def commit(self, offsets=None, timeout_ms=None):
        if self._grupo is None: raise IllegalStateError("Requires group_id")
        S.GRUPOS.setdefault(self._grupo, {}).update({tuple(tp): v.offset for tp, v in offsets.items()} if offsets else {tuple(tp): v for tp, v in self._pos.items()})

    def committed(self, partition, metadata=False, timeout_ms=None):
        if self._grupo is None: raise IllegalStateError("Requires group_id")
        v = S.GRUPOS.get(self._grupo, {}).get(tuple(partition))
        return None if v is None else OffsetAndMetadata(v, "", 0) if metadata else v

    def beginning_offsets(self, partitions): return {TopicPartition(*tp): 0 for tp in partitions}
    def end_offsets(self, partitions): return {TopicPartition(*tp): self._fin(tp) for tp in partitions}
    def topics(self): return set(S.TEMAS)
    def partitions_for_topic(self, topic): return set(range(len(S.TEMAS[topic]))) if topic in S.TEMAS else None
    def bootstrap_connected(self): return not self._cerrado

    def close(self, autocommit=True, timeout_ms=None):
        if self._cerrado: return
        if autocommit and self._solo and self._grupo and self._listo: self.commit()
        self._cerrado = True
        if self in S.VIVOS: S.VIVOS.remove(self)

    def __enter__(self): return self
    def __exit__(self, *a): self.close()
    def __getattr__(self, n): sin_simular(self, n)


KafkaConsumer.__module__ = "kafka.consumer.group"
