from kafka import _servidor as S
from kafka.errors import KafkaTimeoutError
from pyspark.errors import NoSimulado

# Lo que se puede ajustar en cada cliente. Lo que aquí no cambia nada, se acepta y ya está.
CLIENTE = {"bootstrap_servers", "client_id", "request_timeout_ms", "retry_backoff_ms", "metadata_max_age_ms", "security_protocol", "ssl_cafile", "ssl_certfile", "ssl_keyfile", "ssl_password", "sasl_mechanism",
           "sasl_plain_username", "sasl_plain_password", "api_version", "connections_max_idle_ms", "reconnect_backoff_ms"}
PRODUCTOR = CLIENTE | {"key_serializer", "value_serializer", "acks", "compression_type", "retries", "batch_size", "linger_ms", "buffer_memory", "max_block_ms", "max_request_size", "enable_idempotence", "delivery_timeout_ms",
                       "max_in_flight_requests_per_connection", "partitioner", "transactional_id", "allow_auto_create_topics"}
CONSUMIDOR = CLIENTE | {"group_id", "key_deserializer", "value_deserializer", "auto_offset_reset", "enable_auto_commit", "auto_commit_interval_ms", "consumer_timeout_ms", "max_poll_records", "max_poll_interval_ms",
                        "session_timeout_ms", "heartbeat_interval_ms", "fetch_min_bytes", "fetch_max_bytes", "fetch_max_wait_ms", "max_partition_fetch_bytes", "check_crcs", "isolation_level", "allow_auto_create_topics",
                        "partition_assignment_strategy", "exclude_internal_topics", "group_instance_id"}


def conecta(configs, error, vale=CLIENTE):
    if malos := [k for k in configs if k not in vale]:
        raise error(f"Unrecognized configs: {({k: configs[k] for k in malos}) if error is ValueError else set(malos)}")
    donde = configs.get("bootstrap_servers", "localhost")
    if donde != "localhost" and not S.responde(donde): raise KafkaTimeoutError(f"Unable to bootstrap from {donde if isinstance(donde, str) else ','.join(donde)}")


def sin_simular(o, n):
    if n.startswith("_"): raise AttributeError(n)
    raise NoSimulado(f"{type(o).__name__}.{n}()")
