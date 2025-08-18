from google.cloud import dataform_v1beta1
from airflow.providers.google.common.hooks.base_google import GoogleBaseHook
from airflow.exceptions import AirflowException  
import time

class DataformJobManager:
    def __init__(self, project_id, location, repository_id, workspace_id, gcp_conn_id):
        self.project_id = project_id
        self.location = location
        self.repository_id = repository_id
        self.workspace_id = workspace_id
        self.gcp_conn_id = gcp_conn_id
        self.client = self.create_client()

    def create_client(self):
        hook = GoogleBaseHook(gcp_conn_id=self.gcp_conn_id)
        credentials = hook.get_credentials()
        return dataform_v1beta1.DataformClient(credentials=credentials)

    def get_repository_path(self):
        return f"projects/{self.project_id}/locations/{self.location}/repositories/{self.repository_id}"

    def get_workspace_path(self):
        return f"{self.get_repository_path()}/workspaces/{self.workspace_id}"

    def create_compilation_result(self):
        repository_path = self.get_repository_path()
        workspace_path = self.get_workspace_path()

        return self.client.create_compilation_result(
            parent=repository_path,
            compilation_result={"workspace": workspace_path}
        )

    def trigger_job(self, project_id, schema=None, name=None, tags=None, folders=None, monitor=True):
        print("Disparando o job do Dataform...")  # Log para monitoramento
        try:
            compilation_result = self.create_compilation_result()
            
            invocation_config = {}

            if schema and name:
                invocation_config["included_targets"] = [
                    {"database": project_id, "schema": schema, "name": name}
                ]
            if tags:
                invocation_config["included_tags"] = tags
            if folders:
                invocation_config["included_directories"] = folders

            
            response = self.client.create_workflow_invocation(
                parent=self.get_repository_path(),
                workflow_invocation={
                    "compilation_result": compilation_result.name,
                    "invocation_config": invocation_config
                }
            )

            print(f"Job disparado com sucesso. Nome do workflow invocation: {response.name}")  # Log para monitoramento

            if monitor:
                status = self.trigger_and_monitor_job(response.name)
                return status
            else:
                return response.name

        except Exception as e:
            print(f"Falha ao disparar o job: {str(e)}")
            raise AirflowException(f"Falha ao disparar o job: {str(e)}")

    def get_job_status(self, workflow_invocation_name):
        response = self.client.get_workflow_invocation(name=workflow_invocation_name)
        return response.state

    def trigger_and_monitor_job(self, workflow_invocation_name, polling_interval=10):

        print("Iniciando o monitoramento do job Dataform...")  
        while True:
            status = self.get_job_status(workflow_invocation_name)
            print(f"Status atual do job: {status}")  

            if status == 1:  # RUNNING
                pass
            elif status in [3, 4]:  #FAILED ou CANCELLED
                raise AirflowException(f"Job falhou ou foi cancelado. Status: {status}")
            elif status == 2:  #SUCCEEDED
                break

            time.sleep(polling_interval)

        print(f"Job finalizado com status: {status}") 
        return status
