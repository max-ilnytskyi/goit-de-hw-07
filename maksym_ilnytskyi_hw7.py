from datetime import datetime
from airflow import DAG
from airflow.operators.python import (
    PythonOperator,
    BranchPythonOperator,
    get_current_context,
)
from airflow.providers.mysql.operators.mysql import MySqlOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.utils.trigger_rule import TriggerRule

# config
MYSQL_CONN_ID = "goit_mysql_db_maksym_ilnytskyi_hw7"
TARGET_TABLE = "olympic_dataset.maksym_ilnytskyi_hw7"
LONG_DELAY_SECONDS = 35
SHORT_DELAY_SECONDS = 5


def choose_medal():
    import random

    return random.choice(["Bronze", "Silver", "Gold"])


def branch_on_medal():
    ctx = get_current_context()
    medal = ctx["ti"].xcom_pull(task_ids="pick_medal")
    return f"calc_{medal}"


def sleep_delay():
    import time
    import random

    time.sleep(random.choice([LONG_DELAY_SECONDS, SHORT_DELAY_SECONDS]))


create_table_sql = f"""
CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
  id INT AUTO_INCREMENT PRIMARY KEY,
  medal_type VARCHAR(16) NOT NULL,
  `count` INT NOT NULL,
  created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB;
"""


def insert_sql(medal: str) -> str:
    return f"""
    INSERT INTO {TARGET_TABLE} (medal_type, `count`, created_at)
    SELECT '{medal}', COUNT(*), NOW()
    FROM olympic_dataset.athlete_event_results
    WHERE medal = '{medal}';
    """


with DAG(
    dag_id="maksym_ilnytskyi_hw7_dag",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["homework", "airflow", "mysql"],
) as dag:

    create_table = MySqlOperator(
        task_id="create_table",
        mysql_conn_id=MYSQL_CONN_ID,
        sql=create_table_sql,
    )

    pick_medal = PythonOperator(
        task_id="pick_medal",
        python_callable=choose_medal,
    )

    pick_medal_task = BranchPythonOperator(
        task_id="pick_medal_task",
        python_callable=branch_on_medal,
    )

    calc_Bronze = MySqlOperator(
        task_id="calc_Bronze",
        mysql_conn_id=MYSQL_CONN_ID,
        sql=insert_sql("Bronze"),
    )

    calc_Silver = MySqlOperator(
        task_id="calc_Silver",
        mysql_conn_id=MYSQL_CONN_ID,
        sql=insert_sql("Silver"),
    )

    calc_Gold = MySqlOperator(
        task_id="calc_Gold",
        mysql_conn_id=MYSQL_CONN_ID,
        sql=insert_sql("Gold"),
    )

    generate_delay = PythonOperator(
        task_id="generate_delay",
        python_callable=sleep_delay,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    check_for_correctness = SqlSensor(
        task_id="check_for_correctness",
        conn_id=MYSQL_CONN_ID,
        sql=f"""
        SELECT MAX(created_at) >= (NOW() - INTERVAL 30 SECOND)
        FROM {TARGET_TABLE};
        """,
        poke_interval=5,
        timeout=60,
        mode="poke",
    )

    create_table >> pick_medal >> pick_medal_task
    pick_medal_task >> [calc_Bronze, calc_Silver, calc_Gold] >> generate_delay
    generate_delay >> check_for_correctness
