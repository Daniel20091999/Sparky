class PySparkException(Exception):
    def __init__(self, clase, mensaje, sqlstate=None):
        self._clase = clase
        super().__init__(f"[{clase}] {mensaje}" + (f" SQLSTATE: {sqlstate}" if sqlstate else ""))

    def getCondition(self):
        return self._clase

    getErrorClass = getCondition


class AnalysisException(PySparkException): ...
class ParseException(AnalysisException): ...
class ArithmeticException(PySparkException): ...
class NumberFormatException(PySparkException): ...
class PySparkTypeError(PySparkException, TypeError): ...
class PySparkValueError(PySparkException, ValueError): ...
class PySparkAttributeError(PySparkException, AttributeError): ...


class NoSimulado(PySparkException, NotImplementedError):
    """Existe en Spark real, pero este simulador no lo cubre."""

    def __init__(self, que):
        super().__init__("SIMULADOR", f"{que} existe en Spark real, pero el simulador del curso no lo incluye.")
