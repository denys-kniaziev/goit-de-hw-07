import os

import pendulum
from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.utils.trigger_rule import TriggerRule

from medal_tasks import branch_for_medal, generate_delay, is_fresh, is_stale, pick_medal


MYSQL_CONN_ID = os.getenv("HW07_MYSQL_CONN_ID", "mysql_hw07")

with DAG(
    dag_id="hw07_medal_counts_denys_kniaziev",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    render_template_as_native_obj=True,
    default_args={"owner": "denys_kniaziev", "retries": 0},
    params={
        "delay_seconds": Param(5, type="integer", minimum=0, maximum=120),
        "medal": Param(None, type=["null", "string"], enum=[None, "Bronze", "Silver", "Gold"]),
    },
    tags=["hw07", "mysql", "branching"],
) as dag:
    create_table = SQLExecuteQueryOperator(
        task_id="create_table", conn_id=MYSQL_CONN_ID,
        sql="sql/create_table.sql", autocommit=True,
    )

    pick_medal_task = PythonOperator(
        task_id="pick_medal", python_callable=pick_medal,
        op_kwargs={"medal": "{{ params.medal }}"},
    )

    branch = BranchPythonOperator(
        task_id="pick_medal_task", python_callable=branch_for_medal,
        op_kwargs={"medal": "{{ ti.xcom_pull(task_ids='pick_medal') }}"},
    )

    medal_branches = [
        SQLExecuteQueryOperator(
            task_id=f"calc_{medal}", conn_id=MYSQL_CONN_ID,
            sql="sql/count_medals.sql", parameters={"medal": medal}, autocommit=True,
        )
        for medal in ("Bronze", "Silver", "Gold")
    ]

    delay = PythonOperator(
        task_id="generate_delay", python_callable=generate_delay,
        op_kwargs={"seconds": "{{ params.delay_seconds }}"},
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    sensor = SqlSensor(
        task_id="check_for_correctness", conn_id=MYSQL_CONN_ID,
        sql="sql/freshness.sql", success=is_fresh, failure=is_stale,
        fail_on_empty=True, poke_interval=1, timeout=15, mode="poke",
    )

    create_table >> pick_medal_task >> branch
    branch >> medal_branches
    medal_branches >> delay >> sensor
