"""Write archive files to the S3-compatible data lake (SeaweedFS here, any S3 store in general)."""

import boto3
from botocore.client import BaseClient
from botocore.exceptions import ClientError

MISSING_BUCKET_CODES = {"404", "NoSuchBucket"}


def make_s3_client(endpoint: str, access_key: str, secret_key: str) -> BaseClient:
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name="us-east-1",
    )


def ensure_bucket(client: BaseClient, bucket: str) -> None:
    """Create the bucket if it does not exist. Raises on any other problem, such as wrong keys."""
    try:
        client.head_bucket(Bucket=bucket)
    except ClientError as error:
        if error.response["Error"]["Code"] not in MISSING_BUCKET_CODES:
            raise
        client.create_bucket(Bucket=bucket)


def write_files(client: BaseClient, bucket: str, files: dict[str, bytes]) -> None:
    """Write each file. Raises if one is not stored, so the caller does not commit offsets."""
    for key, content in files.items():
        client.put_object(Bucket=bucket, Key=key, Body=content, ContentType="application/x-ndjson")
