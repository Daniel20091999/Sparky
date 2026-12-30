import collections

TopicPartition = collections.namedtuple("TopicPartition", ["topic", "partition"])
OffsetAndMetadata = collections.namedtuple("OffsetAndMetadata", ["offset", "metadata", "leader_epoch"])
RecordMetadata = collections.namedtuple("RecordMetadata", ["topic", "partition", "topic_partition", "offset", "timestamp", "checksum", "serialized_key_size", "serialized_value_size", "serialized_header_size"])
ConsumerRecord = collections.namedtuple("ConsumerRecord", ["topic", "partition", "leader_epoch", "offset", "timestamp", "timestamp_type", "key", "value", "headers", "checksum", "serialized_key_size",
                                                           "serialized_value_size", "serialized_header_size"])
