import logging
import os
import re
import requests
from datetime import datetime
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from airflow.hooks.http_hook import HttpHook
from utils.bucket_manager import BucketManager

class ApiFetchOperator(BaseOperator):

    template_fields = ('endpoint', 'gcs_destination_path')

    @apply_defaults
    def __init__(self,
                 http_conn_id: str,
                 gcp_conn_id: str,
                 destination_bucket_name: str,
                 gcs_destination_path: str,
                 endpoint: str,
                 api_params: dict = None,
                 api_headers: dict = None,
                 *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.http_conn_id = http_conn_id
        self.gcp_conn_id = gcp_conn_id
        self.destination_bucket_name = destination_bucket_name
        self.gcs_destination_path = gcs_destination_path
        self.endpoint = endpoint
        self.api_params = api_params or {}
        self.api_headers = api_headers or {}

    def execute(self, context):
        gcs_file_manager = BucketManager(
            bucket_name=self.destination_bucket_name,
            gcp_conn_id=self.gcp_conn_id
        )
        http_hook = HttpHook(method='GET', http_conn_id=self.http_conn_id)
        local_file_path = None
        
        logging.info(f"Calling API endpoint: {self.endpoint}")
        
        try:
            response = http_hook.run(
                endpoint=self.endpoint,
                data=self.api_params,
                headers=self.api_headers
            )
            
            logging.info(f"API returned status code: {response.status_code}")
            response.raise_for_status()

            if not response.content:
                raise ValueError("API returned an empty response body.")

            base_name, extension = self._get_filename_parts_from_headers(response)
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            final_gcs_filename = f"{base_name}_{timestamp}{extension}"
            local_file_path = f"/tmp/{final_gcs_filename}"
            
            logging.info(f"Saving response to temporary file: {local_file_path}")
            with open(local_file_path, 'wb') as f:
                f.write(response.content)

            gcs_full_path = os.path.join(self.gcs_destination_path, final_gcs_filename)
            logging.info(
                f"Uploading '{local_file_path}' to 'gs://{self.destination_bucket_name}/{gcs_full_path}'"
            )
            gcs_file_manager.upload_file(local_file_path, gcs_full_path)
            logging.info("Upload to GCS completed successfully.")

        except requests.exceptions.HTTPError as http_err:
            logging.error(f"HTTP error occurred while calling API: {http_err}")
            raise
        except Exception as e:
            logging.error(f"An unexpected error occurred: {e}")
            raise
        finally:
            if local_file_path and os.path.exists(local_file_path):
                logging.info(f"Removing temporary file: {local_file_path}")
                os.remove(local_file_path)

    def _get_filename_parts_from_headers(self, response) -> tuple[str, str]:
        content_disposition = response.headers.get('content-disposition')
        if content_disposition:
            filename_match = re.search(r'filename="?([^"]+)"?', content_disposition)
            if filename_match:
                filename = filename_match.group(1)
                base_name, extension = os.path.splitext(filename)
                if extension:
                    logging.info(f"Detected filename '{base_name}' and extension '{extension}' from API headers.")
                    return base_name, extension
        
        raise ValueError("Could not determine filename from 'Content-Disposition' header.")