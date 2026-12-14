"""Clients for the offsite storage that press picks for a backup.

Press sends `auth` with ACCESS_KEY, SECRET_KEY, REGION, PROVIDER and ENDPOINT_URL.
PROVIDER is press's label for the Backup Bucket: "AWS S3" or "OCI".
"""

from __future__ import annotations

import os


def get_s3_client(auth: dict, config=None):
    import boto3
    from botocore.config import Config

    options = {
        "aws_access_key_id": auth["ACCESS_KEY"],
        "aws_secret_access_key": auth["SECRET_KEY"],
        "config": config or Config(),
    }
    if auth.get("REGION"):
        options["region_name"] = auth["REGION"]
    # AWS keeps boto3's own endpoint, so an old endpoint on a press record changes nothing
    if auth.get("PROVIDER") == "OCI":
        options["endpoint_url"] = get_oci_endpoint(auth)
        # OCI buckets with namespace scope only answer path-style requests
        options["config"] = options["config"].merge(Config(s3={"addressing_style": "path"}))
    return boto3.client("s3", **options)


def get_rclone_s3_options(auth: dict) -> tuple[list[str], dict]:
    """rclone's S3 flags and environment. Raises KeyError for missing or unknown auth keys."""
    rclone_provider, endpoint = get_rclone_provider(auth)
    flags = [
        "--s3-provider",
        rclone_provider,
        "--s3-region",
        auth["REGION"],
        "--s3-endpoint",
        endpoint,
        "--s3-env-auth=true",
    ]
    # Credentials go via env so they stay out of the process table. GOMEMLIMIT and
    # GOGC cap rclone's Go heap, so it stays a small earlyoom target.
    env = {
        **os.environ,
        "GOMEMLIMIT": "400MiB",
        "GOGC": "20",
        "AWS_ACCESS_KEY_ID": auth["ACCESS_KEY"],
        "AWS_SECRET_ACCESS_KEY": auth["SECRET_KEY"],
    }
    return flags, env


def get_rclone_provider(auth: dict) -> tuple[str, str]:
    """rclone's --s3-provider value and the endpoint. Raises KeyError for an unknown PROVIDER."""
    if auth["PROVIDER"] == "AWS S3":
        return "AWS", f"s3.{auth['REGION']}.amazonaws.com"
    if auth["PROVIDER"] == "OCI":
        # rclone has no OCI entry for S3, so it goes as "Other" with OCI's S3 endpoint
        return "Other", get_oci_endpoint(auth)
    raise KeyError(auth["PROVIDER"])


def get_oci_endpoint(auth: dict) -> str:
    # Without it boto3 and rclone fall back to AWS, so fail instead
    if not auth.get("ENDPOINT_URL"):
        raise ValueError("OCI offsite storage needs ENDPOINT_URL")
    return auth["ENDPOINT_URL"]
