"""
BigQuery container module, see: https://github.com/testcontainers/testcontainers-python/pull/393
"""

from testcontainers.core.container import DockerContainer
from google.cloud.bigquery import Client as BigQueryClient
from google.api_core.client_options import ClientOptions
from google.auth.credentials import AnonymousCredentials


class BigQueryContainer(DockerContainer):
    """
    Docker container to emulate BigQuery, based on ghcr.io/goccy/bigquery-emulator image.

    Example:

        .. doctest::

            >>> from testcontainers.core.waiting_utils import wait_for_logs

            >>> with BigQueryContainer() as bigquery:
            ...    wait_for_logs(bigquery, "gRPC server listening", timeout=60)
            ...    client = bigquery.get_client()
            ...    result = client.query("SELECT 1").result()
            ...    print(result.total_rows)
    """
    def __init__(self, image: str = "ghcr.io/goccy/bigquery-emulator:latest", project: str = "test-project",
                 http_port: int = 9050, grpc_port: int = 9060, **kwargs) -> None:
        super(BigQueryContainer, self).__init__(image=image, **kwargs)
        self.project = project
        self.http_port = http_port
        self.grpc_port = grpc_port
        self.with_exposed_ports(http_port, grpc_port)
        command = [
            "--project", project,
            "--port", str(http_port),
            "--grpc-port", str(grpc_port),
        ]
        self.with_command(' '.join(command))

    def get_emulator_http_endpoint(self) -> str:
        return f"http://{self.get_container_host_ip()}:{self.get_exposed_port(self.http_port)}"

    def get_emulator_grpc_endpoint(self) -> str:
        return f"{self.get_container_host_ip()}:{self.get_exposed_port(self.grpc_port)}"

    def get_client(self) -> BigQueryClient:
        client_options = ClientOptions(api_endpoint=self.get_emulator_http_endpoint())
        return BigQueryClient(
            project=self.project,
            client_options=client_options,
            credentials=AnonymousCredentials(),
        )

    def get_storage_client(self):
        from google.cloud.bigquery_storage_v1 import BigQueryReadClient
        client_options = ClientOptions(api_endpoint=self.get_emulator_grpc_endpoint())
        return BigQueryReadClient(
            client_options=client_options,
            credentials=AnonymousCredentials(),
        )
