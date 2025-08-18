import logging
from typing import Dict
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook

class ValidateFileRowCounts(BaseOperator):
    @apply_defaults
    def __init__(self,
                 gcp_conn_id: str,
                 project_id: str,
                 dataset_id: str,
                 table_id: str,
                 task_id_xcom: str,
                 location: str = 'us-central-1',
                 file_name_column: str = 'file_name',
                 *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.gcp_conn_id = gcp_conn_id
        self.project_id = project_id
        self.dataset_id = dataset_id
        self.table_id = table_id
        self.task_id_xcom = task_id_xcom
        self.location = location
        self.file_name_column = file_name_column

    def execute(self, context):
        ti = context['ti']
        file_row_counts = ti.xcom_pull(
            task_ids=self.task_id_xcom,
            key='file_row_counts'
        )
        
        if not file_row_counts:
            raise ValueError("No data found in XCom. Please check the previous task.")
        
        logging.info(f"Row counts retrieved from XCom: {file_row_counts}")
        
        bq_hook = BigQueryHook(
            gcp_conn_id=self.gcp_conn_id,
            use_legacy_sql=False,
            location=self.location
        )
        
        file_names = list(file_row_counts.keys())
        escaped_files = [f"'{f.replace("'", "''")}'" for f in file_names]
        files_list = ", ".join(escaped_files)
        
        query = f"""
            SELECT 
                {self.file_name_column} as file_name,
                COUNT(*) as row_count
            FROM 
                `{self.project_id}.{self.dataset_id}.{self.table_id}`
            WHERE
                {self.file_name_column} IN ({files_list})
            GROUP BY 
                {self.file_name_column}
        """
        
        logging.info(f"Executing BigQuery query for specific files:\n{query}")
        
        client = bq_hook.get_client()
        query_job = client.query(query, location=self.location)
        records = query_job.result()
        
        bq_counts = {record.file_name: record.row_count for record in records}
        logging.info(f"Row counts in BigQuery for queried files: {bq_counts}")
        
        validation_results = {}
        all_counts_match = True
        
        for file_name, xcom_count in file_row_counts.items():
            bq_count = bq_counts.get(file_name)
            
            if bq_count is None:
                validation_results[file_name] = {
                    'status': 'ERROR',
                    'message': f'File not found in BigQuery table',
                    'xcom_count': xcom_count,
                    'bq_count': None
                }
                all_counts_match = False
            elif xcom_count != bq_count:
                validation_results[file_name] = {
                    'status': 'ERROR',
                    'message': f'Count mismatch (XCom: {xcom_count} ≠ BigQuery: {bq_count})',
                    'xcom_count': xcom_count,
                    'bq_count': bq_count
                }
                all_counts_match = False
            else:
                validation_results[file_name] = {
                    'status': 'SUCCESS',
                    'message': f'Valid count ({xcom_count} rows)',
                    'xcom_count': xcom_count,
                    'bq_count': bq_count
                }
        
        logging.info("Validation results:")
        for file_name, result in validation_results.items():
            logging.info(f"{file_name}: {result['message']}")
        
        ti.xcom_push(key='validation_results', value=validation_results)
        
        if not all_counts_match:
            error_message = "One or more row counts don't match between XCom and BigQuery"
            logging.error(error_message)
            raise ValueError(error_message)
        
        logging.info("All row counts match between XCom and BigQuery for processed files!")
        return validation_results