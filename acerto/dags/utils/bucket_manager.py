import os
import logging
from datetime import datetime
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from google.api_core.exceptions import TooManyRequests
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

class BucketManager:
    def __init__(self, bucket_name: str, gcp_conn_id: str):
       
        self.bucket_name = bucket_name
        self.gcp_conn_id = gcp_conn_id

        logging.info(f"Initializing BucketManager with bucket {bucket_name} and connection {gcp_conn_id}")
    
        self.gcs_hook = GCSHook(gcp_conn_id=self.gcp_conn_id)
        self.client = self.gcs_hook.get_conn()
        self.bucket = self.client.bucket(bucket_name)

    @retry(
        stop=stop_after_attempt(5),  
        wait=wait_exponential(multiplier=1, min=4, max=60),  
        retry=retry_if_exception_type(TooManyRequests),  
    )

    def upload_file(self, source_file_path: str, destination_blob_path: str, content_type: str = None):

        try:
            logging.info(f"Uploading file {source_file_path} to {destination_blob_path} in bucket {self.bucket_name}")
            blob = self.bucket.blob(destination_blob_path)
            blob.upload_from_filename(source_file_path, content_type=content_type)
        except TooManyRequests as e:
            logging.warning(f"Rate limit exceeded while uploading file {source_file_path}. Retrying...")
            raise  
        except Exception as e:
            logging.error(f"Failed to upload file {source_file_path}: {e}")
            raise

    def download_file(self, blob_path: str, destination_file_path: str):

        try:
            logging.info(f"Downloading file {blob_path} to {destination_file_path} from bucket {self.bucket_name}")
            blob = self.bucket.blob(blob_path)
            blob.download_to_filename(destination_file_path)
            logging.info(f"File {blob_path} downloaded successfully to {destination_file_path}")
        except Exception as e:
            logging.error(f"Failed to download file {blob_path}: {e}")
            raise

    def copy_blob(self, source_blob_path: str, destination_blob_path: str):

        try:
            logging.info(f"Copying file from {source_blob_path} to {destination_blob_path} in bucket {self.bucket_name}")
            source_blob = self.bucket.blob(source_blob_path)
            destination_blob = self.bucket.blob(destination_blob_path)
            
            token = None
            while True:
                token, _, _ = destination_blob.rewrite(source_blob, token=token)
                if not token:
                    break
            logging.info(f"File {source_blob_path} successfully copied to {destination_blob_path}")
        except Exception as e:
            logging.error(f"Failed to copy file {source_blob_path}: {e}")
            raise

    def move_blob(self, source_blob_path: str, destination_blob_path: str):

        try:
            logging.info(f"Moving file from {source_blob_path} to {destination_blob_path} in bucket {self.bucket_name}")
            source_blob = self.bucket.blob(source_blob_path)
            self.bucket.rename_blob(source_blob, destination_blob_path)
            logging.info(f"File {source_blob_path} successfully moved to {destination_blob_path}")
        except Exception as e:
            logging.error(f"Failed to move file {source_blob_path}: {e}")
            raise

    def delete_blob(self, blob_path: str):
  
        try:
            logging.info(f"Deleting file {blob_path} from bucket {self.bucket_name}")
            blob = self.bucket.blob(blob_path)
            blob.delete()
            logging.info(f"File {blob_path} deleted successfully")
        except Exception as e:
            logging.error(f"Failed to delete file {blob_path}: {e}")
            raise

    def generate_unique_filename(self, id_dag: str) -> str:
 
        timestamp = datetime.now().strftime("%Y%m%d%H%M%S")
        return f"{id_dag}_{timestamp}.log"

    def list_files(self, prefix: str):

        logging.info(f"Listing files with prefix {prefix} in bucket {self.bucket_name}")
        blobs = self.gcs_hook.list(bucket_name=self.bucket_name, prefix=prefix)
        files = [blob for blob in blobs if not blob.endswith('/')]
        logging.info(f"Found {len(files)} files")
        return files

    def list_files_remove(self, prefix: str):

        logging.info(f"Listing files with prefix {prefix} in bucket {self.bucket_name}")
        blobs = self.gcs_hook.list(bucket_name=self.bucket_name, prefix=prefix)
        files = [blob for blob in blobs]
        logging.info(f"Found {len(files)} files")
        return files

    def get_file_size(self, blob_path: str) -> int:

        try:
            logging.info(f"Getting file size for {blob_path} in bucket {self.bucket_name}")
            blob = self.bucket.blob(blob_path)
            blob.reload()
            size = blob.size
            logging.info(f"File {blob_path} has size of {size} bytes ({size / (1024 * 1024):.2f} MB)")
            return size
        except Exception as e:
            logging.error(f"Failed to get file size for {blob_path}: {e}")
            raise