import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import os
import logging
import json
import re
import xml.etree.ElementTree as ET
import chardet
import gzip
from datetime import datetime
from utils.bucket_manager import BucketManager
from typing import List, Dict, Any

class ConvertIntoParquet:
    def __init__(self, bucket_name: str, gcp_conn_id: str):
        self.file_manager = BucketManager(bucket_name=bucket_name, gcp_conn_id=gcp_conn_id)
        self.files_processed = 0
        self.errors = 0
        self.bucket_name = bucket_name

        task_logger = logging.getLogger("airflow.task")
        task_logger.info(f"ConvertIntoParquet start to bucket: {bucket_name}")

    def save_to_parquet(self, df: pd.DataFrame, destination_path: str):
 
        temp_file_path = f'/tmp/temp_file_{self.files_processed}.parquet' 
        self.files_processed += 1

        try:
            df = df.fillna("NULL") 

            for col in df.columns:
                if not pd.api.types.is_string_dtype(df[col]):
                    try:
                        df[col] = df[col].astype(str)
                    except:
                        df[col] = df[col].apply(lambda x: str(x) if x is not None else "NULL")

            table = pa.Table.from_pandas(df)
            pq.write_table(table, temp_file_path)
            self.file_manager.upload_file(temp_file_path, destination_path)
            
            if self.files_processed % 1000 == 0:
                logging.info(f"Milestone: {self.files_processed} files processed to bucket {self.bucket_name}")

        except Exception as e:
            self.errors += 1
            if self.errors <= 5: 
                logging.error(f"Error #{self.errors} to process the file: {str(e)}")
            elif self.errors == 6:
                logging.error("Many Errors!")

        finally:
            if os.path.exists(temp_file_path):
                os.remove(temp_file_path)

    def convert_df_to_parquet(self, df: pd.DataFrame, temp_file_path: str):
        try:
            table = pa.Table.from_pandas(df)
            pq.write_table(table, temp_file_path)
        except Exception as e:
            raise

    def cleanup_temp_file(self, temp_file_path: str):
        try:
            if os.path.exists(temp_file_path):
                os.remove(temp_file_path)
        except Exception as e:
            pass 

    def convert_and_save_to_parquet(self, input_file_path: str, destination_path: str, file_type: str = None, delimiter: str = ','):
        if not file_type:
            file_type = os.path.splitext(input_file_path)[-1].lower()[1:]
        
        try:
            if file_type in ['csv', 'txt']:
                df = self.convert_csv_to_df(input_file_path, delimiter)
            else:
                raise ValueError(f"Unsupported file type: {file_type}")
                
            self.save_to_parquet(df, destination_path)
            
        except Exception as e:
            if self.errors <= 5:
                self.errors += 1
                logging.error(f"Erro na conversão de {file_type}: {str(e)}")
            
        
    def convert_csv_to_df(self, input_file_path: str, delimiter: str) -> pd.DataFrame:
        with open(input_file_path, 'rb') as file:
            result = chardet.detect(file.read())
            original_encoding = result['encoding']
        
        try:
            df = pd.read_csv(input_file_path, delimiter=delimiter, encoding=original_encoding)
            df = df.astype(str)
            return df
        except Exception as e:
            try:
                df = pd.read_csv(input_file_path, delimiter=delimiter, encoding='utf-8')
                df = df.astype(str)
                return df
            except:
                raise 


