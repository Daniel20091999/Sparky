"""KafkaAdminClient: crear, mirar y borrar temas."""
import re
import uuid

from kafka import _servidor as S
from kafka._comun import conecta, sin_simular
from kafka.errors import InvalidPartitionsError, InvalidReplicationFactorError, InvalidTopicError, KafkaConfigurationError, TopicAlreadyExistsError, UnknownTopicOrPartitionError
from kafka.structs import OffsetAndMetadata, TopicPartition


class NewTopic:
    def __init__(self, name, num_partitions=-1, replication_factor=-1, replica_assignments=None, topic_configs=None):
        self.name, self.num_partitions, self.replication_factor, self.replica_assignments, self.topic_configs = name, num_partitions, replication_factor, replica_assignments or {}, topic_configs or {}


def _nombre(n):
    if not re.fullmatch(r"[A-Za-z0-9._\-]{1,249}", n): raise InvalidTopicError(f"Topic name is invalid: '{n}' contains one or more characters other than ASCII alphanumerics, '.', '_' and '-'")


class KafkaAdminClient:
    def __init__(self, **configs): conecta(configs, KafkaConfigurationError)

    def create_topics(self, new_topics, timeout_ms=None, validate_only=False, raise_errors=True, wait_for_metadata=False):
        for t in new_topics:
            _nombre(t.name)
            if t.name in S.TEMAS: raise TopicAlreadyExistsError(f"Topic '{t.name}' already exists.")
            n = 1 if t.num_partitions == -1 else t.num_partitions
            if n < 1: raise InvalidPartitionsError("Number of partitions must be larger than 0.")
            if t.replication_factor not in (-1, 1): raise InvalidReplicationFactorError(f"Unable to replicate the partition {t.replication_factor} time(s): The target replication factor of {t.replication_factor} cannot be reached because only 1 broker(s) are registered.")
            if not validate_only: S.crear(t.name, n)
        return {"topics": [{"name": t.name, "error_code": 0, "error_message": None, "num_partitions": len(S.TEMAS.get(t.name, ())) or t.num_partitions, "replication_factor": 1} for t in new_topics]}

    def delete_topics(self, topics, timeout_ms=None, raise_errors=True):
        for t in topics:
            if t not in S.TEMAS: raise UnknownTopicOrPartitionError("This server does not host this topic-partition.")
            del S.TEMAS[t]
            for g in S.GRUPOS.values():
                for tp in [tp for tp in g if tp[0] == t]: del g[tp]
        return {"responses": [{"name": t, "error_code": 0, "error_message": None} for t in topics]}

    def create_partitions(self, topic_partitions, timeout_ms=None, validate_only=False, raise_errors=True):
        for t, n in topic_partitions.items():
            n = getattr(n, "total_count", n)
            if t not in S.TEMAS: raise UnknownTopicOrPartitionError("This server does not host this topic-partition.")
            if n <= len(S.TEMAS[t]): raise InvalidPartitionsError(f"The topic {t} currently has {len(S.TEMAS[t])} partition(s); {n} would not be an increase.")
            S.TEMAS[t] += [[] for _ in range(n - len(S.TEMAS[t]))]
        return {"results": [{"name": t, "error_code": 0, "error_message": None} for t in topic_partitions]}

    def list_topics(self): return ([S.INTERNO] if S.GRUPOS else []) + list(S.TEMAS)

    def describe_topics(self, topics=None):
        return [{"error_code": 0 if t in S.TEMAS else 3, "name": t, "topic_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, t)) if t in S.TEMAS else None, "is_internal": False,
                 "partitions": [{"error_code": 0, "partition_index": p, "leader_id": 1, "leader_epoch": 0, "replica_nodes": [1], "isr_nodes": [1], "offline_replicas": []} for p in range(len(S.TEMAS.get(t, ())))]}
                for t in (self.list_topics() if topics is None else topics) if t != S.INTERNO]

    def list_groups(self): return [{"group_id": g, "protocol_type": "consumer", "group_state": "Stable" if any(c._grupo == g for c in S.VIVOS) else "Empty", "group_type": "classic"} for g in S.GRUPOS]

    def list_group_offsets(self, group_ids):
        return {g: {TopicPartition(*tp): OffsetAndMetadata(v, "", 0 if v else -1) for tp, v in S.GRUPOS.get(g, {}).items()} for g in ([group_ids] if isinstance(group_ids, str) else group_ids)}

    def close(self): ...
    def __getattr__(self, n): sin_simular(self, n)
