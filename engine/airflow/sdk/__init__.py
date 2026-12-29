from .._motor import (DAG, Asset, BaseOperator, BaseSensorOperator, CronDataIntervalTimetable, CronTriggerTimetable, DagRunState, DeltaTriggerTimetable, ExceptionRetryPolicy, NoSimulado, Param, RetryAction, RetryRule, TaskGroup,
                      TaskInstance, TaskInstanceState, TriggerRule, Variable, XComArg, chain, cross_downstream, dag, get_current_context, macros, task)

NO = set("AssetAlias AssetAll AssetAny AssetOrTimeSchedule AssetWatcher BaseHook BaseNotifier Connection Context DeadlineAlert DeadlineReference EdgeModifier Label Metadata MultipleCronTriggerTimetable ObjectStoragePath PokeReturnValue RetryDecision RetryPolicy "
         "CronPartitionTimetable DeltaDataIntervalTimetable EventsTimetable PartitionedAssetTimetable asset chain_linear conf result setup task_group teardown".split())


def __getattr__(k):
    if k in NO: raise NoSimulado(f"`airflow.sdk.{k}` existe en Airflow, pero esta web no lo imita.")
    raise AttributeError(k)
