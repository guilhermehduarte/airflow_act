import requests
import logging
from airflow.models import Variable

SUCCESS_WEBHOOK_URL = Variable.get("GOOGLE_CHAT_SUCCESS")
FAILURE_WEBHOOK_URL = Variable.get("GOOGLE_CHAT_FAILURE")
AIRFLOW_URL = Variable.get("AIRFLOW_URL")

class Monitoring:
    def __init__(self, success_webhook_url=SUCCESS_WEBHOOK_URL, failure_webhook_url=FAILURE_WEBHOOK_URL):
        self.success_webhook_url = success_webhook_url
        self.failure_webhook_url = failure_webhook_url
        self.skipped_webhook_url = failure_webhook_url

    def send_chat_message(self, message_text, webhook_url):
        message = {"text": message_text}
        try:
            response = requests.post(webhook_url, json=message)
            response.raise_for_status()
            logging.info("Message sent to Google Chat successfully.")
        except requests.exceptions.RequestException as e:
            logging.error(f"Failed to send message to Google Chat: {e}")

    def format_failure_message(self, dag_id, task_id, execution_date, log_url):
        return (f"**DAG Failed**: {dag_id}\n"
                f"**Execution Date**: {execution_date}\n"
                f"**Log URL**: {log_url}")

    def format_success_message(self, dag_id, task_id, execution_date, log_url):
        return (f"**DAG Succeeded**: {dag_id}\n"
                f"**Execution Date**: {execution_date}\n"
                f" **Log URL**: {log_url}")

    def format_skipped_message(self, dag_id, task_id, execution_date, log_url):
        return (f"**DAG Skipped**: {dag_id}\n"
                f"**Execution Date**: {execution_date}\n"
                f" **Log URL**: {log_url}")

    def send_failure_message(self, dag_id, task_id, execution_date, log_url):
        message = self.format_failure_message(dag_id, task_id, execution_date, log_url)
        self.send_chat_message(message, self.failure_webhook_url)

    def send_success_message(self, dag_id, task_id, execution_date, log_url):
        message = self.format_success_message(dag_id, task_id, execution_date, log_url)
        self.send_chat_message(message, self.success_webhook_url)

    def send_skipped_message(self, dag_id, task_id, execution_date, log_url):
        message = self.format_skipped_message(dag_id, task_id, execution_date, log_url)
        self.send_chat_message(message, self.skipped_webhook_url)

    def success_callback(self, context):
        self.send_success_message(
            context['dag'].dag_id,
            context['task'].task_id,
            context['execution_date'].isoformat(),
            context['task_instance'].log_url.replace("http://localhost:8080", AIRFLOW_URL)
        )

    def failure_callback(self, context):
        self.send_failure_message(
            context['dag'].dag_id,
            context['task'].task_id,
            context['execution_date'].isoformat(),
            context['task_instance'].log_url.replace("http://localhost:8080", AIRFLOW_URL)
        )

    def skipped_callback(self, context):
        self.send_skipped_message(
            context['dag'].dag_id,
            context['task'].task_id,
            context['execution_date'].isoformat(),
            context['task_instance'].log_url.replace("http://localhost:8080", AIRFLOW_URL)
        )