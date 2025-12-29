"""
Airflow DAG for Data Quality Monitoring
Monitors CDC lag, data freshness, and data quality metrics
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Default arguments for the DAG
default_args = {
    'owner': 'data_engineering',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

# Define the DAG
dag = DAG(
    'data_quality_monitoring',
    default_args=default_args,
    description='Monitor data quality and CDC lag',
    schedule_interval='0 * * * *',  # Every hour
    catchup=False,
    tags=['monitoring', 'data_quality', 'cdc'],
)


def check_cdc_lag(**context):
    """Compare OLTP vs OLAP record counts to detect CDC lag"""
    oltp_hook = PostgresHook(postgres_conn_id='postgres_oltp')
    olap_hook = PostgresHook(postgres_conn_id='postgres_olap')
    
    tables = ['customers', 'accounts', 'transactions', 'merchants']
    lag_report = []
    
    for table in tables:
        # Get OLTP count
        oltp_query = f"SELECT COUNT(*) FROM oltp.{table}"
        oltp_count = oltp_hook.get_first(oltp_query)[0]
        
        # Get OLAP staging count
        olap_query = f"SELECT COUNT(*) FROM olap.stg_{table}"
        olap_count = olap_hook.get_first(olap_query)[0]
        
        # Calculate lag
        lag = oltp_count - olap_count
        lag_percentage = (lag / oltp_count * 100) if oltp_count > 0 else 0
        
        lag_report.append({
            'table': table,
            'oltp_count': oltp_count,
            'olap_count': olap_count,
            'lag': lag,
            'lag_percentage': lag_percentage
        })
        
        print(f"Table: {table}")
        print(f"  OLTP: {oltp_count:,} records")
        print(f"  OLAP: {olap_count:,} records")
        print(f"  Lag: {lag:,} records ({lag_percentage:.2f}%)")
        
        # Alert if lag is too high
        if lag_percentage > 5:  # More than 5% lag
            print(f"  ⚠️ WARNING: High lag detected for {table}!")
    
    # Store results in XCom
    context['task_instance'].xcom_push(key='cdc_lag_report', value=lag_report)
    
    return lag_report


def check_data_freshness(**context):
    """Check if data is being loaded recently"""
    hook = PostgresHook(postgres_conn_id='postgres_olap')
    
    tables = ['stg_transactions', 'stg_customers', 'stg_accounts', 'stg_merchants']
    freshness_report = []
    
    for table in tables:
        query = f"""
            SELECT 
                MAX(loaded_at) as last_loaded,
                COUNT(*) as record_count,
                COUNT(CASE WHEN loaded_at > NOW() - INTERVAL '5 minutes' THEN 1 END) as recent_count
            FROM olap.{table}
        """
        result = hook.get_first(query)
        
        if result:
            last_loaded, record_count, recent_count = result
            
            if last_loaded:
                time_since_last_load = (datetime.now() - last_loaded).total_seconds() / 60
                
                freshness_report.append({
                    'table': table,
                    'last_loaded': last_loaded,
                    'time_since_last_load_minutes': time_since_last_load,
                    'record_count': record_count,
                    'recent_count': recent_count
                })
                
                print(f"Table: {table}")
                print(f"  Last loaded: {last_loaded}")
                print(f"  Time since last load: {time_since_last_load:.1f} minutes")
                print(f"  Recent records (last 5 min): {recent_count}")
                
                # Alert if data is stale
                if time_since_last_load > 10:  # More than 10 minutes
                    print(f"  ⚠️ WARNING: Stale data detected for {table}!")
        else:
            print(f"No data found in {table}")
    
    # Store results in XCom
    context['task_instance'].xcom_push(key='freshness_report', value=freshness_report)
    
    return freshness_report


def check_data_quality(**context):
    """Check for data quality issues"""
    hook = PostgresHook(postgres_conn_id='postgres_olap')
    
    quality_checks = []
    
    # Check for null values in critical columns
    null_check_query = """
        SELECT 
            'stg_transactions' as table_name,
            COUNT(*) as total_records,
            COUNT(CASE WHEN transaction_id IS NULL THEN 1 END) as null_transaction_id,
            COUNT(CASE WHEN account_id IS NULL THEN 1 END) as null_account_id,
            COUNT(CASE WHEN amount IS NULL THEN 1 END) as null_amount
        FROM olap.stg_transactions
    """
    result = hook.get_first(null_check_query)
    
    if result:
        table_name, total_records, null_tx_id, null_account_id, null_amount = result
        
        print(f"Data Quality Check - {table_name}")
        print(f"  Total records: {total_records:,}")
        print(f"  Null transaction_id: {null_tx_id}")
        print(f"  Null account_id: {null_account_id}")
        print(f"  Null amount: {null_amount}")
        
        if null_tx_id > 0 or null_account_id > 0 or null_amount > 0:
            print(f"  ⚠️ WARNING: Null values detected in critical columns!")
    
    # Check for duplicate transaction IDs
    duplicate_check_query = """
        SELECT 
            COUNT(*) as duplicate_count
        FROM (
            SELECT transaction_id, COUNT(*) as cnt
            FROM olap.stg_transactions
            GROUP BY transaction_id
            HAVING COUNT(*) > 1
        ) duplicates
    """
    duplicate_count = hook.get_first(duplicate_check_query)[0]
    
    print(f"Duplicate Check:")
    print(f"  Duplicate transaction IDs: {duplicate_count}")
    
    if duplicate_count > 0:
        print(f"  ⚠️ WARNING: Duplicate transactions detected!")
    
    # Check for negative amounts
    negative_amount_query = """
        SELECT COUNT(*) 
        FROM olap.stg_transactions 
        WHERE amount < 0
    """
    negative_count = hook.get_first(negative_amount_query)[0]
    
    print(f"Amount Validation:")
    print(f"  Negative amounts: {negative_count}")
    
    if negative_count > 0:
        print(f"  ⚠️ WARNING: Negative transaction amounts detected!")
    
    quality_checks.append({
        'null_values': null_tx_id + null_account_id + null_amount,
        'duplicates': duplicate_count,
        'negative_amounts': negative_count
    })
    
    return quality_checks


def generate_monitoring_summary(**context):
    """Generate a summary of all monitoring checks"""
    ti = context['task_instance']
    
    cdc_lag_report = ti.xcom_pull(task_ids='check_cdc_lag', key='cdc_lag_report')
    freshness_report = ti.xcom_pull(task_ids='check_data_freshness', key='freshness_report')
    
    print("\n" + "=" * 60)
    print("  DATA QUALITY MONITORING SUMMARY")
    print("=" * 60)
    print(f"\nTimestamp: {datetime.now()}")
    
    print("\n📊 CDC Lag Summary:")
    if cdc_lag_report:
        total_lag = sum(item['lag'] for item in cdc_lag_report)
        print(f"  Total lag across all tables: {total_lag:,} records")
    
    print("\n⏰ Data Freshness Summary:")
    if freshness_report:
        stale_tables = [item for item in freshness_report if item['time_since_last_load_minutes'] > 10]
        if stale_tables:
            print(f"  ⚠️ {len(stale_tables)} table(s) with stale data")
        else:
            print(f"  ✓ All tables have fresh data")
    
    print("\n" + "=" * 60)


# Task definitions
task_check_cdc_lag = PythonOperator(
    task_id='check_cdc_lag',
    python_callable=check_cdc_lag,
    dag=dag,
)

task_check_freshness = PythonOperator(
    task_id='check_data_freshness',
    python_callable=check_data_freshness,
    dag=dag,
)

task_check_quality = PythonOperator(
    task_id='check_data_quality',
    python_callable=check_data_quality,
    dag=dag,
)

task_generate_summary = PythonOperator(
    task_id='generate_monitoring_summary',
    python_callable=generate_monitoring_summary,
    dag=dag,
)

# Define task dependencies
[task_check_cdc_lag, task_check_freshness, task_check_quality] >> task_generate_summary

