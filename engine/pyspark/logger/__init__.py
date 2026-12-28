"""PySparkLogger: el registro en JSON que trae Spark 4. Mismo formato, letra a letra."""
import json
import logging
import traceback

SPARK_LOG_SCHEMA = ("ts TIMESTAMP, level STRING, msg STRING, context map<STRING, STRING>, exception STRUCT<class STRING, msg STRING, "
                    "stacktrace ARRAY<STRUCT<class STRING, method STRING, file STRING, line STRING>>>, logger STRING")


class JSONFormatter(logging.Formatter):
    default_msec_format = "%s.%03d"

    def __init__(self, ensure_ascii=False): super().__init__(); self._ascii = ensure_ascii

    def format(self, record):
        d = {"ts": self.formatTime(record, self.datefmt), "level": record.levelname, "logger": record.name, "msg": record.getMessage(), "context": record.__dict__.get("context", {})}
        if record.exc_info:
            tipo, valor, tb = record.exc_info
            d["exception"] = {"class": tipo.__name__ if tipo else "UnknownException", "msg": str(valor),
                              "stacktrace": [{"class": None, "method": f.name, "file": f.filename, "line": str(f.lineno)} for f in traceback.extract_tb(tb)]}
        return json.dumps(d, ensure_ascii=self._ascii)


class PySparkLogger(logging.Logger):
    def __init__(self, name="PySparkLogger"):
        super().__init__(name, level=logging.WARN)
        self.addHandler(logging.StreamHandler())

    def addHandler(self, handler): handler.setFormatter(JSONFormatter()); super().addHandler(handler)

    @staticmethod
    def getLogger(name=None):
        antes = logging.getLoggerClass()
        logging.setLoggerClass(PySparkLogger)
        try: return logging.getLogger(name)
        finally: logging.setLoggerClass(antes)

    def _log(self, level, msg, args, exc_info=None, extra=None, stack_info=False, stacklevel=1, **kwargs):
        if extra is not None: kwargs["extra"] = extra
        super()._log(level=level, msg=msg, args=args, exc_info=exc_info, extra={"context": kwargs}, stack_info=stack_info, stacklevel=stacklevel)
