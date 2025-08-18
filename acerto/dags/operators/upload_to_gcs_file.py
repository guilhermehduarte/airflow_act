import logging
import os
import zipfile
import gzip
import shutil
import pandas as pd
from datetime import datetime
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from utils.bucket_manager import BucketManager

class UploadToGCSFile(BaseOperator):

    template_fields = ('source_file_path', 'destination_path')

    @apply_defaults
    def __init__(self,
                 gcp_conn_id: str,
                 source_bucket_name: str,
                 source_file_path: str,
                 destination_bucket_name: str,
                 destination_path: str,
                 delimiter: str,
                 product_name: str,
                 context_name: str,
                 cod_orgm: str,
                 cod_source: str,
                 *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.gcp_conn_id = gcp_conn_id
        self.source_bucket_name = source_bucket_name
        self.source_file_path = source_file_path
        self.destination_bucket_name = destination_bucket_name
        self.destination_path = destination_path
        self.delimiter = delimiter
        self.product_name = product_name
        self.context_name = context_name
        self.cod_orgm = cod_orgm
        self.cod_source = cod_source

    def execute(self, context):
        source_fm = BucketManager(bucket_name=self.source_bucket_name, gcp_conn_id=self.gcp_conn_id)
        dest_fm = BucketManager(bucket_name=self.destination_bucket_name, gcp_conn_id=self.gcp_conn_id)
        
        logging.info(f"Listing files in source path: gs://{self.source_bucket_name}/{self.source_file_path}")
        files = source_fm.list_files(self.source_file_path)

        if not files:
            logging.info("No files found to process.")
            return

        processed_files_count = 0
        total_rows_processed = 0 

        for index, file_path in enumerate(files, start=1):
            if self.product_name in file_path and not file_path.endswith('/'):
                original_filename = os.path.basename(file_path)
                local_compressed_path = f"/tmp/{original_filename}"
                path_to_read = None
                local_parquet_path = None
                extract_dir = None
                
                try:
                    logging.info(f"[{index}/{len(files)}] Processing file: {file_path}")
                    source_fm.download_file(file_path, local_compressed_path)

                    if zipfile.is_zipfile(local_compressed_path):
                        extract_dir = f"/tmp/unzipped_{datetime.now().strftime('%Y%m%d%H%M%S%f')}"
                        path_to_read = self.extract_zip(local_compressed_path, extract_dir)
                    elif local_compressed_path.endswith(".gz"):
                        path_to_read = self.extract_gzip(local_compressed_path)
                    else:
                        logging.warning(f"File {original_filename} is not a zip or gz file. Skipping.")
                        continue
                    
                    logging.info(f"Reading data from extracted file: {path_to_read}")

                    df = None

                    try:
                        logging.info(f"Attempting to read and parse data from extracted file: {path_to_read}")
                        df = pd.read_csv(path_to_read, sep=self.delimiter, dtype=str, engine='python', encoding='latin-1')
                    except Exception as e:
                        error_msg = f"Failed to read or parse the CSV file '{original_filename}'. It may be corrupted or malformed. Error: {e}"
                        logging.error(error_msg)
                        raise

                    if df.empty:
                        error_msg = f"File '{original_filename}' was parsed successfully but is empty."
                        logging.error(error_msg)
                        raise ValueError(error_msg)
                    
                    file_row_count = len(df) 
                    total_rows_processed += file_row_count
                    logging.info(f"Successfully read and validated file. DataFrame contains {file_row_count} rows.")

                    df['cod_orgm'] = self.cod_orgm
                    df['cod_source'] = self.cod_source
                    df['file_name'] = original_filename
                    df['dth_proc_elt'] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

                    parquet_filename = f"{os.path.splitext(original_filename)[0]}_{datetime.now().strftime('%Y%m%d%H%M%S')}.parquet"
                    local_parquet_path = f"/tmp/{parquet_filename}"
                    df.to_parquet(local_parquet_path, index=False)

                    destination_blob_path = os.path.join(self.destination_path, self.context_name, self.product_name, parquet_filename)
                    logging.info(f"Uploading final Parquet to: gs://{self.destination_bucket_name}/{destination_blob_path}")
                    source_fm.upload_file(local_parquet_path, destination_blob_path)
                    
                    now = datetime.now()
                    historical_original_path = f"historical/batch/{self.context_name}/{self.product_name}/{now.strftime('%Y/%m/%d')}/original/{original_filename}"
                    historical_parquet_path = f"historical/batch/{self.context_name}/{self.product_name}/{now.strftime('%Y/%m/%d')}/parquet/{parquet_filename}"

                    logging.info(f"Uploading original file to historical path: {historical_original_path}")
                    dest_fm.upload_file(local_compressed_path, historical_original_path)

                    logging.info(f"Uploading Parquet to historical path: {historical_parquet_path}")
                    dest_fm.upload_file(local_parquet_path, historical_parquet_path)
                    
                    processed_files_count += 1
                    logging.info(f"Successfully processed file: {original_filename}")

                except Exception as e:
                    logging.error(f"Failed to process file {file_path}: {e}")
                
                finally:

                    logging.debug("Starting cleanup for this iteration.")
                    if local_compressed_path and os.path.exists(local_compressed_path):
                        os.remove(local_compressed_path)
                    if local_parquet_path and os.path.exists(local_parquet_path):
                        os.remove(local_parquet_path)
                    if extract_dir and os.path.isdir(extract_dir):
                        shutil.rmtree(extract_dir, ignore_errors=True)
        
        logging.info(f"Processing completed: {processed_files_count}/{len(files)} files processed successfully.")
        
       
        ti = context['ti']
        ti.xcom_push(key='total_rows_processed', value=total_rows_processed)
        logging.info(f"Pushed total processed rows to XCom: {total_rows_processed}")


    def extract_zip(self, local_path: str, extract_dir: str) -> str:
        logging.info(f"Extracting ZIP archive '{local_path}' to unique directory '{extract_dir}'")
        os.makedirs(extract_dir, exist_ok=True)
        with zipfile.ZipFile(local_path, 'r') as zip_ref:
            zip_ref.extractall(extract_dir)

        for file in os.listdir(extract_dir):
            if file.endswith((".csv", ".txt")):
                data_file = os.path.join(extract_dir, file)
                logging.info(f"Data file found: {data_file}")
                return data_file
        
        raise FileNotFoundError(f"No .csv or .txt file found in the ZIP archive: {local_path}")

    def extract_gzip(self, local_path: str) -> str:
        extracted_path = local_path[:-3]
        logging.info(f"Extracting GZIP archive '{local_path}' to '{extracted_path}'")
        with gzip.open(local_path, 'rb') as gz_file:
            with open(extracted_path, 'wb') as extracted_file:
                shutil.copyfileobj(gz_file, extracted_file)
        return extracted_path