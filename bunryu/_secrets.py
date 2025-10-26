from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from mypy_boto3_ssm import SSMClient
else:
    type SSMClient = Any


# https://boto3.amazonaws.com/v1/documentation/api/latest/reference/services/ssm/client/get_parameter.html
def from_ssm_param(path: str) -> str:
    import boto3

    ssm_client: SSMClient = boto3.client("ssm")
    parameter = ssm_client.get_parameter(Name=path, WithDecryption=True)
    return parameter["Parameter"]["Value"]  # type: ignore


# The resource name in the format "projects/*/secrets/*/versions/*" or "projects/*/locations/*/secrets/*/versions/*".
# Usually "projects/*/secrets/*/versions/latest".
def from_google_cloud_secret(path: str) -> str:
    from google.cloud import secretmanager_v1

    client = secretmanager_v1.SecretManagerServiceClient()
    request = secretmanager_v1.AccessSecretVersionRequest()
    request.name = path
    response = client.access_secret_version(request=request)
    return response.payload.data.decode()


def from_file(file_path: str | Path) -> str:
    """Easy way to read secrets from files, e.g. mounted Kubernetes secrets."""
    path = Path(file_path)
    if not path.is_file():
        raise FileNotFoundError(f"Secret file not found: {path}")
    return path.read_text().strip()
