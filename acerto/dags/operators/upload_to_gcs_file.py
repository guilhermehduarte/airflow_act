import logging
import os
import zipfile
import gzip
import shutil
import pandas as pd
from datetime import datetime
from airflow.models import BaseOperator
from airflow.utils.decorators import apply_defaults
from utils.convert_into_parquet import ConvertIntoParquet
from utils.bucket_manager import BucketManager

class UploadToGCSFile(BaseOperator):

    @apply_defaults
    def __init__(self,
                 source_bucket_name: str,
                 destination_bucket_name: str,
                 source_file_path: str,
                 destination_path: str,
                 gcp_conn_id: str,
                 context_name: str,
                 product_name: str,
                 cod_orgm: str,
                 cod_source: str,
                 delimiter: str,
                 *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.source_bucket_name = source_bucket_name
        self.destination_bucket_name = destination_bucket_name
        self.source_file_path = source_file_path
        self.destination_path = destination_path
        self.gcp_conn_id = gcp_conn_id
        self.context_name = context_name
        self.product_name = product_name
        self.cod_orgm = cod_orgm
        self.cod_source = cod_source
        self.delimiter = delimiter

    def execute(self, context):
        source_fm = BucketManager(bucket_name=self.source_bucket_name, gcp_conn_id=self.gcp_conn_id)
        dest_fm = BucketManager(bucket_name=self.destination_bucket_name, gcp_conn_id=self.gcp_conn_id)
        
        logging.info(f"Listing files in source path: gs://{self.source_bucket_name}/{self.source_file_path}")
        files = source_fm.list_files(self.source_file_path)

        if not files:
            logging.info("No files found to process.")
            return

        total_files = len(files)
        processed_files = 0

        for index, file_path in enumerate(files, start=1):
            if self.product_name in file_path and not file_path.endswith('/'):
                local_path_compressed = None
                local_path_extracted = None
                local_parquet_path = None
                
                try:
                    original_filename = file_path.split('/')[-1]
                    local_path_compressed = f"/tmp/{original_filename}"
                    
                    logging.info(f"[{index}/{total_files}] Downloading file: {file_path}")
                    source_fm.download_file(file_path, local_path_compressed)

                    if zipfile.is_zipfile(local_path_compressed):
                        local_path_extracted = self.extract_zip(local_path_compressed)
                    elif local_path_compressed.endswith(".gz"):
                        local_path_extracted = self.extract_gzip(local_path_compressed)
                    else:
                        logging.warning(f"File {original_filename} is not a zip or gz file. Skipping.")
                        continue

                    df = pd.read_csv(local_path_extracted, sep=self.delimiter, dtype=str)

                    df['cod_orgm'] = self.cod_orgm
                    df['cod_source'] = self.cod_source
                    df['file_name'] = original_filename
                    df['dth_proc_elt'] = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

                    parquet_filename = f"{self.product_name}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.parquet"
                    local_parquet_path = f"/tmp/{parquet_filename}"
                    df.to_parquet(local_parquet_path)

                    destination_blob_path = f"{self.destination_path}/parquet/{parquet_filename}"
                    historical_original_path = f"historical/batch/{self.context_name}/{self.product_name}/{datetime.now().strftime('%Y')}/{datetime.now().strftime('%m')}/{datetime.now().strftime('%d')}/original/{original_filename}"
                    historical_parquet_path = f"historical/batch/{self.context_name}/{self.product_name}/{datetime.now().strftime('%Y')}/{datetime.now().strftime('%m')}/{datetime.now().strftime('%d')}/parquet/{original_filename}"

                    logging.info(f"Uploading final Parquet to: gs://{self.destination_bucket_name}/{destination_blob_path}")
                    dest_fm.upload_file(local_parquet_path, destination_blob_path)
                    
                    logging.info(f"Uploading historical original file to: gs://{self.destination_bucket_name}/{historical_original_path}")
                    dest_fm.upload_file(local_path_compressed, historical_original_path)
                    
                    logging.info(f"Uploading historical Parquet to: gs://{self.destination_bucket_name}/{historical_parquet_path}")
                    dest_fm.upload_file(local_parquet_path, historical_parquet_path)

                    processed_files += 1
                    logging.info(f"[{index}/{total_files}] Finished processing file: {original_filename}")

                except Exception as e:
                    logging.error(f"Error processing file {file_path}: {e}")
                
                finally:
                    if local_path_compressed and os.path.exists(local_path_compressed):
                        os.remove(local_path_compressed)
                    if local_path_extracted and os.path.exists(local_path_extracted):
                        os.remove(local_path_extracted)
                    if local_parquet_path and os.path.exists(local_parquet_path):
                        os.remove(local_parquet_path)


        logging.info(f"Processing completed: {processed_files}/{total_files} files processed successfully.")

    def extract_zip(self, local_path):
        logging.info(f"Extracting ZIP archive: {local_path}")
        extract_dir = "/tmp/unzipped_files"

        if os.path.exists(extract_dir):
            shutil.rmtree(extract_dir)
        os.makedirs(extract_dir)

        with zipfile.ZipFile(local_path, 'r') as zip_ref:
            zip_ref.extractall(extract_dir)

        for file in os.listdir(extract_dir):
            if file.endswith((".csv", ".txt")):
                data_file = os.path.join(extract_dir, file)
                logging.info(f"Data file extracted: {data_file}")
                return data_file
        
        raise FileNotFoundError("No CSV or TXT file found in the ZIP archive")

    def extract_gzip(self, local_path):
        logging.info(f"Extracting GZIP archive: {local_path}")
        extracted_path = local_path[:-3] # Remove a extensão .gz
        with gzip.open(local_path, 'rb') as gz_file:
            with open(extracted_path, 'wb') as extracted_file:
                shutil.copyfileobj(gz_file, extracted_file)
        
        logging.info(f"File extracted to: {extracted_path}")
        return extracted_path