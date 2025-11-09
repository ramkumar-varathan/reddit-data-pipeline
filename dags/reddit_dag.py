from airflow import DAG
from datetime import datetime, timedelta
import sys
import os
from airflow.providers.standard.operators.python import PythonOperator

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from pipelines.extract_reddit_pipeline import extract_reddit_data_pipeline
from pipelines.aws_s3_pipeline import upload_to_s3_pipeline

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2025, 11, 8),
    'retries': 1,
    'retry_delay': timedelta(seconds=5),
}

file_postfix = datetime.now().strftime("%Y%m%d%H%M%S")

dag = DAG(
    dag_id=f"etl_reddit_pipeline",
    default_args=default_args,
    schedule='@daily',  # This DAG will run daily at midnight
    catchup=False,
)

# extract reddit data
extract_data = PythonOperator(
    task_id='extract_reddit_data',
    python_callable=extract_reddit_data_pipeline,
    op_kwargs={
        'filename': f'reddit_file_{file_postfix}',
        'subreddit': 'dataengineering',
        'time_filter': 'day',
        'limit': 100
    },
    dag=dag,
)

# load reddit csv file to aws s3
upload_to_s3 = PythonOperator(
    task_id= 'upload_reddit_to_s3',
    python_callable= upload_to_s3_pipeline,
    dag= dag,
)

extract_data >> upload_to_s3