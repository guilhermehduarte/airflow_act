import pendulum
import logging

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable

from operators.api_fetch_operator import ApiFetchOperator
from operators.upload_to_gcs_file import UploadToGCSFile
from operators.validate_file_row_counts import ValidateFileRowCounts
from utils.dataform import DataformJobManager


GCP_CONN_ID = "google_cloud_default"
KAGGLE_CONN_ID = "kaggle_api"
BUCKET_NAME = "staging-acerto"
BUCKET_ARCHIVE = 'archive-acerto'
STAGING_ZONE_PATH = "staging"
CLEAN_ZONE_PATH = "send_clean_zone"
KAGGLE_API_ENDPOINT = "api/v1/datasets/download/kyanyoga/sample-sales-data"
BIGQUERY_PROJECT = "utility-subset-469219-a0" 
BIGQUERY_DATASET = "corporate_sales"       
BIGQUERY_TABLE = "acerto_sales_kaggle" 

def trigger_dataform_workflow(project_id, repository_id, location, workspace_id, gcp_conn_id, schema, name):
    job_manager = DataformJobManager(project_id, location, repository_id, workspace_id, gcp_conn_id)
    job_manager.trigger_job(project_id, schema, name)
    logging.info(f"Dataform job for {project_id}.{schema}.{name} triggered successfully")

default_args = {
    'owner': 'eng_dados_acerto',
    'start_date': pendulum.datetime(2025, 8, 16, tz="America/Sao_Paulo"),
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
}

with DAG(
    dag_id="dag_acerto_kaggle",
    default_args=default_args,
    schedule=None,
    catchup=False,
    tags=["acerto", "corporate", "batch", "sales"],
) as dag:
    
    fetch_sales_data_from_api = ApiFetchOperator(
        task_id="fetch_sales_data_from_api",
        http_conn_id=KAGGLE_CONN_ID,
        gcp_conn_id=GCP_CONN_ID,
        endpoint=KAGGLE_API_ENDPOINT,
        destination_bucket_name=BUCKET_NAME,
        gcs_destination_path=STAGING_ZONE_PATH,
    )

    transform_sales_data_to_parquet = UploadToGCSFile(
        task_id="transform_sales_data_to_parquet",
        gcp_conn_id=GCP_CONN_ID,
        source_bucket_name=BUCKET_NAME,
        source_file_path=STAGING_ZONE_PATH,
        destination_bucket_name=BUCKET_ARCHIVE,
        destination_path=CLEAN_ZONE_PATH,
        delimiter=",",
        product_name="sales",
        context_name="corporate",
        cod_orgm="DA7C1B2519415D312411F058C3C72E86",
        cod_source="AC4BA34C9218A72270D305D2DE643C92",
    )

    dataform_clean_task = PythonOperator(
        task_id='dataform_clean_trigger',
        python_callable=trigger_dataform_workflow,
        op_args=[
            Variable.get("DATAFORM_PROJECT"),
            Variable.get("DATAFORM_REPOSITORY_ID"),
            'us-central1',
            Variable.get("DATAFORM_WORKSPACE_ID"),
            Variable.get("GCP_CONN_ID"),
            'corporate_sales',
            'acerto_sales_kaggle',
        ],
        dag=dag
    )

    validate_row_counts = ValidateFileRowCounts(
        task_id="validate_row_counts",
        gcp_conn_id=GCP_CONN_ID,
        project_id=BIGQUERY_PROJECT,
        dataset_id=BIGQUERY_DATASET,
        table_id=BIGQUERY_TABLE,
        task_id_xcom="transform_sales_data_to_parquet",
        location = "us-central-1",
        file_name_column="file_name",
    )

    fetch_sales_data_from_api >> transform_sales_data_to_parquet >> dataform_clean_task >> validate_row_counts