import pendulum
import logging
from airflow.exceptions import AirflowFailException

from airflow.models.dag import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.models import Variable

from operators.api_fetch_operator import ApiFetchOperator
from operators.upload_to_gcs_file import UploadToGCSFile
from operators.validate_file_row_counts import ValidateFileRowCounts

from utils.dataform import DataformJobManager
from utils.monitoring import Monitoring 

monitoring = Monitoring()

def check_generate_error():
    generate_error = Variable.get("GENERATE_ERROR", default_var="false")
    if generate_error.lower() == "true":
        return "fetch_sales_data_from_api"
    else:
        return "fail_dag_purposefully"

def fail_purposefully():
    raise AirflowFailException("Failing the DAG purposefully as GENERATE_ERROR is false")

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
    on_success_callback=monitoring.success_callback,
    on_failure_callback=monitoring.failure_callback,
) as dag:
    
    start = DummyOperator(task_id="start")
    
    check_condition = BranchPythonOperator(
        task_id="check_generate_error_condition",
        python_callable=check_generate_error
    )
    
    fail_dag_purposefully = PythonOperator(
        task_id="fail_dag_purposefully",
        python_callable=fail_purposefully,
        trigger_rule="all_done"
    )
    
    fetch_sales_data_from_api = ApiFetchOperator(
        task_id="fetch_sales_data_from_api",
        http_conn_id=Variable.get("KAGGLE_CONN_ID"),
        gcp_conn_id=Variable.get("GCP_CONN_ID"),
        endpoint=Variable.get("KAGGLE_API_ENDPOINT"),
        destination_bucket_name=Variable.get("BUCKET_RAW_NAME"),
        gcs_destination_path=Variable.get("STAGING_ZONE_PATH"),
    )

    transform_sales_data_to_parquet = UploadToGCSFile(
        task_id="transform_sales_data_to_parquet",
        gcp_conn_id=Variable.get("GCP_CONN_ID"),
        source_bucket_name=Variable.get("BUCKET_RAW_NAME"),
        source_file_path=Variable.get("STAGING_ZONE_PATH"),
        destination_bucket_name=Variable.get("BUCKET_ARCHIVE"),
        destination_path=Variable.get("CLEAN_ZONE_PATH"),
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
    )

    validate_row_counts = ValidateFileRowCounts(
        task_id="validate_row_counts",
        gcp_conn_id=Variable.get("GCP_CONN_ID"),
        project_id=Variable.get("BIGQUERY_PROJECT"),
        dataset_id=Variable.get("BIGQUERY_DATASET"),
        table_id=Variable.get("BIGQUERY_TABLE"),
        task_id_xcom="transform_sales_data_to_parquet",
        location="us-central1",
        file_name_column="file_name",
    )
    
    end = DummyOperator(
        task_id="end",
        trigger_rule="none_failed_or_skipped"
    )

    start >> check_condition
    check_condition >> [fetch_sales_data_from_api, fail_dag_purposefully]
    fetch_sales_data_from_api >> transform_sales_data_to_parquet >> dataform_clean_task >> validate_row_counts >> end
    fail_dag_purposefully >> end