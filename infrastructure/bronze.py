"""Shared access to checksummed Bronze objects."""

import hashlib
import os
from contextlib import closing

import boto3
from botocore.config import Config


def bronze_client():
    endpoint = os.getenv("FPL_S3_ENDPOINT")
    if not endpoint:
        return boto3.client("s3")

    # SeaweedFS expects /bucket/key on the local endpoint.
    path_style = Config(s3={"addressing_style": "path"})
    return boto3.client("s3", endpoint_url=endpoint, config=path_style)


def list_objects(client, bucket: str, prefix: str):
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            yield obj


def read_object(client, bucket: str, key: str) -> tuple[bytes, dict[str, str]]:
    obj = client.get_object(Bucket=bucket, Key=key)
    with closing(obj["Body"]) as body:
        raw = body.read()
    metadata = obj["Metadata"]
    checksum = hashlib.sha256(raw).hexdigest()
    if checksum != metadata.get("sha256"):
        raise ValueError(f"Checksum mismatch for {key}")
    return raw, metadata
