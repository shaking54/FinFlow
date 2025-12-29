"""
Airflow DAG for dbt Transformation Pipeline
Runs dbt models to transform CDC data into dimensional model
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.postgres.operators.postgres import PostgresOperator

# Default arguments for the DAG
default_args = {
    'owner': 'data_engineering',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
dag = DAG(
    'dbt_transformation_pipeline',
    default_args=default_args,
    description='Run dbt transformations on CDC data',
    schedule_interval='*/15 * * * *',  # Every 15 minutes
    catchup=False,
    tags=['dbt', 'transformation', 'cdc'],
)


def check_staging_data_freshness(**context):
    """Check if staging data is fresh enough to proceed"""
    hook = PostgresHook(postgres_conn_id='postgres_olap')
    
    # Check each staging table
    tables = ['stg_transactions', 'stg_customers', 'stg_accounts', 'stg_merchants']
    
    for table in tables:
        query = f"""
            SELECT 
                COUNT(*) as record_count,
                MAX(loaded_at) as last_loaded
            FROM olap.{table}
        """
        result = hook.get_first(query)
        
        if result:
            record_count, last_loaded = result
            print(f"Table {table}: {record_count} records, last loaded: {last_loaded}")
            
            # Check if data is stale (more than 10 minutes old)
            if last_loaded:
                time_diff = datetime.now() - last_loaded
                if time_diff.total_seconds() > 600:  # 10 minutes
                    print(f"Warning: {table} data is {time_diff.total_seconds()/60:.1f} minutes old")
        else:
            print(f"Warning: No data found in {table}")
    
    return True


# Task 1: Check data freshness
check_freshness = PythonOperator(
    task_id='check_staging_data_freshness',
    python_callable=check_staging_data_freshness,
    dag=dag,
)

# Task 2: dbt deps (install dependencies)
dbt_deps = BashOperator(
    task_id='dbt_deps',
    bash_command='cd /opt/dbt && dbt deps --profiles-dir /opt/dbt',
    dag=dag,
)

# Task 3: dbt seed (load seed data if any)
dbt_seed = BashOperator(
    task_id='dbt_seed',
    bash_command='cd /opt/dbt && dbt seed --profiles-dir /opt/dbt --target dev',
    dag=dag,
)

# Task 4: dbt run staging models
dbt_run_staging = BashOperator(
    task_id='dbt_run_staging',
    bash_command='cd /opt/dbt && dbt run --profiles-dir /opt/dbt --target dev --select tag:staging',
    dag=dag,
)

# Task 5: dbt run dimension models
dbt_run_dimensions = BashOperator(
    task_id='dbt_run_dimensions',
    bash_command='cd /opt/dbt && dbt run --profiles-dir /opt/dbt --target dev --select tag:dimension',
    dag=dag,
)

# Task 6: dbt run fact models
dbt_run_facts = BashOperator(
    task_id='dbt_run_facts',
    bash_command='cd /opt/dbt && dbt run --profiles-dir /opt/dbt --target dev --select tag:fact',
    dag=dag,
)

# Task 7: dbt run analytics models
dbt_run_analytics = BashOperator(
    task_id='dbt_run_analytics',
    bash_command='cd /opt/dbt && dbt run --profiles-dir /opt/dbt --target dev --select tag:analytics',
    dag=dag,
)

# Task 8: dbt test
dbt_test = BashOperator(
    task_id='dbt_test',
    bash_command='cd /opt/dbt && dbt test --profiles-dir /opt/dbt --target dev',
    dag=dag,
)

# Task 9: dbt docs generate
dbt_docs = BashOperator(
    task_id='dbt_docs_generate',
    bash_command='cd /opt/dbt && dbt docs generate --profiles-dir /opt/dbt --target dev',
    dag=dag,
)

# Define task dependencies
check_freshness >> dbt_deps >> dbt_seed >> dbt_run_staging
dbt_run_staging >> dbt_run_dimensions >> dbt_run_facts >> dbt_run_analytics
dbt_run_analytics >> dbt_test >> dbt_docs

