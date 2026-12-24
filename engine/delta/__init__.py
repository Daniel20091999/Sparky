from delta.tables import DeltaTable

__version__ = "4.5.0"
__all__ = ["DeltaTable", "configure_spark_with_delta_pip", "__version__"]


def configure_spark_with_delta_pip(spark_session_builder, extra_packages=None):
    """En Spark real descarga el conector. El simulador ya lo trae."""
    return spark_session_builder
