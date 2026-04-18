from airflow import DAG
from airflow.providers.mysql.operators.mysql import MySqlOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.utils.trigger_rule import TriggerRule
from datetime import datetime
import random
import time

# Функція для випадкового вибору медалі
def pick_medal_type():
    return random.choice(['Bronze', 'Silver', 'Gold'])

# Функція для логіки розгалуження
def branch_logic(ti):
    # Дістаємо обрану медаль з попереднього кроку через XCom
    chosen_medal = ti.xcom_pull(task_ids='pick_medal')
    return f'calc_{chosen_medal.lower()}'

# Функція для затримки. Генеруємо випадкове число, для того щоб були успішні і неуспішні запуски
def delay_execution():
    # Генеруємо випадкове число від 5 до 39 секунд
    delay_time = random.randint(5, 39)
    print(f"Затримка для тестування сенсора: {delay_time} секунд...")
    time.sleep(delay_time)

# Основні налаштування DAG
with DAG(
    'marichka_olympic_medals_dag',
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    tags=['hw_marichka']
) as dag:

    # 1. Створення таблиці
    create_table = MySqlOperator(
        task_id='create_table',
        mysql_conn_id='mysql_default',
        sql="""
        CREATE TABLE IF NOT EXISTS marichka_medal_results (
            id INT AUTO_INCREMENT PRIMARY KEY,
            medal_type VARCHAR(10),
            count INT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
        """
    )

    # 2. Випадковий вибір значення
    pick_medal = PythonOperator(
        task_id='pick_medal',
        python_callable=pick_medal_type
    )

    # 3. Розгалуження
    branching = BranchPythonOperator(
        task_id='branching',
        python_callable=branch_logic
    )

    # 4. Три завдання для підрахунку (Bronze, Silver, Gold)
    medal_tasks = []
    for medal in ['Bronze', 'Silver', 'Gold']:
        task = MySqlOperator(
            task_id=f'calc_{medal.lower()}',
            mysql_conn_id='mysql_default',
            sql=f"""
            INSERT INTO marichka_medal_results (medal_type, count)
            SELECT '{medal}', COUNT(*) 
            FROM olympic_dataset.athlete_event_results 
            WHERE medal = '{medal}';
            """
        )
        medal_tasks.append(task)

    # 5. Затримка виконання 
    waiting_task = PythonOperator(
        task_id='waiting_task',
        python_callable=delay_execution,
        trigger_rule=TriggerRule.ONE_SUCCESS
    )

    # 6. Сенсор 
    # Перевіряє, чи є запис не старший за 30 секунд
    check_record_sensor = SqlSensor(
        task_id='check_record_sensor',
        conn_id='mysql_default',
        sql="""
        SELECT 1 FROM marichka_medal_results 
        WHERE created_at >= NOW() - INTERVAL 30 SECOND 
        ORDER BY created_at DESC LIMIT 1;
        """,
        poke_interval=5, # Перевіряти кожні 5 секунд
        timeout=60       # Припинити через хвилину
    )

    # Встановлення залежностей
    create_table >> pick_medal >> branching
    branching >> medal_tasks  # Тут розгалужуємо на 3 таски
    
    for task in medal_tasks:
        task >> waiting_task  # Будь-яка з гілок веде до затримки
        
    waiting_task >> check_record_sensor