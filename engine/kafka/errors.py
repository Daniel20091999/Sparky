"""Los errores de kafka-python, con su número y su texto."""
from pyspark.errors import PySparkException


class KafkaError(RuntimeError):
    retriable = False
    def __str__(self): return type(self).__name__ + (f": {self.args[0]}" if self.args and self.args[0] else "")


class RetriableError(KafkaError): retriable = True
class KafkaTimeoutError(RetriableError): ...
class KafkaConfigurationError(KafkaError): ...
class IllegalStateError(KafkaError): ...


class BrokerResponseError(KafkaError):
    errno, message, description = None, None, None
    def __str__(self): return f"[Error {self.errno}] {super().__str__()}"


class InvalidMetadataError(BrokerResponseError): retriable = True
class UnknownTopicOrPartitionError(InvalidMetadataError): errno = 3
class InvalidTopicError(BrokerResponseError): errno = 17
class TopicAlreadyExistsError(BrokerResponseError): errno = 36
class InvalidPartitionsError(BrokerResponseError): errno = 37
class InvalidReplicationFactorError(BrokerResponseError): errno = 38


class SeQueda(PySparkException):
    """Lo que en el Kafka auténtico deja el programa esperando. En una página web no puede esperar nadie."""
    def __init__(self, t): super().__init__("SIMULADOR", t)
