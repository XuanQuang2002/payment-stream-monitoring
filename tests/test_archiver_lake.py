import pytest
from botocore.exceptions import ClientError

from archiver.lake import ensure_bucket, write_files


def s3_error(code: str) -> ClientError:
    """The error boto3 raises when S3 answers with this code."""
    return ClientError({"Error": {"Code": code, "Message": code}}, "HeadBucket")


class FakeS3:
    """Records calls. head_bucket raises `head_error` if one is given."""

    def __init__(self, head_error: ClientError | None = None):
        self.head_error = head_error
        self.created: list[str] = []
        self.objects: dict[str, bytes] = {}

    def head_bucket(self, Bucket: str) -> None:
        if self.head_error is not None:
            raise self.head_error

    def create_bucket(self, Bucket: str) -> None:
        self.created.append(Bucket)

    def put_object(self, Bucket: str, Key: str, Body: bytes, ContentType: str) -> None:
        self.objects[f"{Bucket}/{Key}"] = Body


def test_existing_bucket_is_not_created_again():
    client = FakeS3()

    ensure_bucket(client, "raw-events")

    assert client.created == []


def test_missing_bucket_is_created():
    client = FakeS3(head_error=s3_error("404"))

    ensure_bucket(client, "raw-events")

    assert client.created == ["raw-events"]


def test_wrong_keys_raise_instead_of_creating():
    client = FakeS3(head_error=s3_error("403"))

    with pytest.raises(ClientError):
        ensure_bucket(client, "raw-events")
    assert client.created == []


def test_every_file_is_written():
    client = FakeS3()
    files = {"date=2026-01-01/a.jsonl": b"1\n", "date=2026-01-02/b.jsonl": b"2\n"}

    write_files(client, "raw-events", files)

    assert client.objects == {
        "raw-events/date=2026-01-01/a.jsonl": b"1\n",
        "raw-events/date=2026-01-02/b.jsonl": b"2\n",
    }
