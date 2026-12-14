import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task, task_group
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

CLICKHOUSE_CONN_ID = "click_test"

def on_failure_alert(context):
    ti = context["task_instance"]
    logging.error(f"[ALERT] Task '{ti.task_id}' in DAG '{ti.dag_id}' failed permanently.")

default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "on_failure_callback": on_failure_alert,
    "sla": timedelta(minutes=15),
}

with DAG(
    dag_id="safeleak_incremental_etl_dag",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["clickhouse", "safeleak", "lab8"],
) as dag:

    wait_for_new_raw_data = SqlSensor(
        task_id="wait_for_new_raw_data",
        conn_id=CLICKHOUSE_CONN_ID,
        sql="""
            SELECT count()
            FROM staging.safeleak_raw
            WHERE record_inserted_at > (
                SELECT max(raw_record_inserted_at)
                FROM storage.safeleak_clean
            )
        """,
        mode="reschedule",
        poke_interval=30,
        timeout=60 * 10,
        soft_fail=True,
        do_xcom_push=True
    )

    @task_group(group_id="load_group")
    def load_group():

        get_max_raw_inserted_at = SQLExecuteQueryOperator(
            task_id="get_max_raw_inserted_at",
            conn_id=CLICKHOUSE_CONN_ID,
            sql="""
                SELECT max(record_inserted_at) as max_raw_inserted_at
                FROM staging.safeleak_raw
                WHERE record_inserted_at > (
                    SELECT max(raw_record_inserted_at)
                    FROM storage.safeleak_clean
                )
            """,
            do_xcom_push=True
        )

        @task(task_id="load_valid_data")
        def load_valid_data(**kwargs) -> int:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            ti = kwargs['ti']

            xcom_result = ti.xcom_pull(task_ids='load_group.get_max_raw_inserted_at')
            if isinstance(xcom_result, list) and len(xcom_result) > 0:
                max_raw_time_raw = xcom_result[0][0] if isinstance(xcom_result[0], (list, tuple)) else xcom_result[0]
            else:
                max_raw_time_raw = xcom_result

            if isinstance(max_raw_time_raw, str):
                max_raw_time = datetime.strptime(max_raw_time_raw, '%Y-%m-%d %H:%M:%S')
            else:
                max_raw_time = max_raw_time_raw
                
            max_target_time = hook.get_first(
                "SELECT max(raw_record_inserted_at) FROM storage.safeleak_clean"
            )[0]

            if not max_target_time:
                max_target_time = datetime(1970, 1, 1, 0, 0, 0)

            rows_before = hook.get_first("SELECT count() FROM storage.safeleak_clean")[0]

            param1 = max_target_time.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
            param2 = max_raw_time.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]

            insert_sql = f"""
                INSERT INTO storage.safeleak_clean
                (event_time, total_residual_current, total_power, 
                branch_1_power, branch_1_current, branch_2_power, branch_2_current,
                branch_3_power, branch_3_current, branch_4_power, branch_4_current,
                branch_5_power, branch_5_current, branch_6_power, branch_6_current,
                branch_7_power, branch_7_current, branch_8_power, branch_8_current,
                branch_9_power, branch_9_current, branch_10_power, branch_10_current,
                branch_11_power, branch_11_current, branch_12_power, branch_12_current,
                synthetic_variant, segment_id, entity_id, raw_record_inserted_at)
                SELECT
                    event_time, total_residual_current, total_power, 
                    branch_1_power, branch_1_current, branch_2_power, branch_2_current,
                    branch_3_power, branch_3_current, branch_4_power, branch_4_current,
                    branch_5_power, branch_5_current, branch_6_power, branch_6_current,
                    branch_7_power, branch_7_current, branch_8_power, branch_8_current,
                    branch_9_power, branch_9_current, branch_10_power, branch_10_current,
                    branch_11_power, branch_11_current, branch_12_power, branch_12_current,
                    synthetic_variant, segment_id, entity_id, '{param2}' as raw_record_inserted_at
                FROM staging.safeleak_valid_view(
                    inserted_at_start = '{param1}',
                    inserted_at_end = '{param2}'
                )
            """
            hook.run(insert_sql)

            rows_after = hook.get_first("SELECT count() FROM storage.safeleak_clean")[0]
            inserted_rows = rows_after - rows_before
            logging.info(f"Inserted valid records: {inserted_rows}")
            return inserted_rows

        @task(task_id="load_error_data")
        def load_error_data(**kwargs) -> int:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            ti = kwargs['ti']

            xcom_result = ti.xcom_pull(task_ids='load_group.get_max_raw_inserted_at')
            if isinstance(xcom_result, list) and len(xcom_result) > 0:
                max_raw_time_raw = xcom_result[0][0] if isinstance(xcom_result[0], (list, tuple)) else xcom_result[0]
            else:
                max_raw_time_raw = xcom_result

            if isinstance(max_raw_time_raw, str):
                max_raw_time = datetime.strptime(max_raw_time_raw, '%Y-%m-%d %H:%M:%S')
            else:
                max_raw_time = max_raw_time_raw
                
            max_target_time = hook.get_first(
                "SELECT max(raw_record_inserted_at) FROM staging.safeleak_errors"
            )[0]
            
            if not max_target_time:
                max_target_time = datetime(1970, 1, 1, 0, 0, 0)

            rows_before = hook.get_first("SELECT count() FROM staging.safeleak_errors")[0]

            param1 = max_target_time.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
            param2 = max_raw_time.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]

            insert_sql = f"""
                INSERT INTO staging.safeleak_errors
                (timestamp, total_residual_current, total_power, 
                branch_1_power, branch_1_current, branch_2_power, branch_2_current,
                branch_3_power, branch_3_current, branch_4_power, branch_4_current,
                branch_5_power, branch_5_current, branch_6_power, branch_6_current,
                branch_7_power, branch_7_current, branch_8_power, branch_8_current,
                branch_9_power, branch_9_current, branch_10_power, branch_10_current,
                branch_11_power, branch_11_current, branch_12_power, branch_12_current,
                synthetic_variant, segment_id, entity_id, 
                _topic, _partition, _offset, _error, _raw_message,
                raw_record_inserted_at, error_reason)
                SELECT
                    timestamp, total_residual_current, total_power, 
                    branch_1_power, branch_1_current, branch_2_power, branch_2_current,
                    branch_3_power, branch_3_current, branch_4_power, branch_4_current,
                    branch_5_power, branch_5_current, branch_6_power, branch_6_current,
                    branch_7_power, branch_7_current, branch_8_power, branch_8_current,
                    branch_9_power, branch_9_current, branch_10_power, branch_10_current,
                    branch_11_power, branch_11_current, branch_12_power, branch_12_current,
                    synthetic_variant, segment_id, entity_id, 
                    _topic, _partition, _offset, _error, _raw_message,
                    '{param2}' as raw_record_inserted_at, error_reason
                FROM staging.safeleak_errors_view(
                    inserted_at_start = '{param1}',
                    inserted_at_end = '{param2}'
                )
            """
            hook.run(insert_sql)

            rows_after = hook.get_first("SELECT count() FROM staging.safeleak_errors")[0]
            inserted_errors = rows_after - rows_before
            logging.info(f"Inserted error records: {inserted_errors}")
            return inserted_errors

        valid = load_valid_data()
        errors = load_error_data()
        
        get_max_raw_inserted_at >> valid
        get_max_raw_inserted_at >> errors
        
        return {"valid": valid, "errors": errors, "max_raw_inserted_at": get_max_raw_inserted_at}

    @task(task_id="check_results")
    def get_check_results(valid_rows: int, error_rows: int) -> dict:
        summary = {"inserted_rows": valid_rows, "inserted_errors": error_rows}
        logging.info(f"Load summary: {summary}")
        return summary

    @task(task_id="notify")
    def do_notify(summary: dict):
        if summary["inserted_rows"] == 0 and summary["inserted_errors"] == 0:
            logging.warning("No new data (inserted=0).")
        else:
            logging.info(f"Load completed: {summary}")

    load_result = load_group()
    
    check_task = get_check_results(load_result["valid"], load_result["errors"])
    notify_task = do_notify(check_task)

    wait_for_new_raw_data >> load_result["max_raw_inserted_at"] >> load_result["valid"] >> check_task >> notify_task
    wait_for_new_raw_data >> load_result["max_raw_inserted_at"] >> load_result["errors"] >> check_task >> notify_task