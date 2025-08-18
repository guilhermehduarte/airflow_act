import pendulum
from airflow.models.dag import DAG
from operators.api_fetch_operator import ApiFetchOperator
from operators.upload_to_gcs_file import UploadToGCSFile 

GCP_CONN_ID = "google_cloud_default"
KAGGLE_CONN_ID = "kaggle_api"
BUCKET_NAME = "staging-acerto"
BUCKET_ARCHIVE = 'archive-acerto'
STAGING_ZONE_PATH = "staging"
CLEAN_ZONE_PATH = "send_clean_zone"
KAGGLE_API_ENDPOINT = "api/v1/datasets/download/kyanyoga/sample-sales-data"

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

    fetch_sales_data_from_api >> transform_sales_data_to_parquet