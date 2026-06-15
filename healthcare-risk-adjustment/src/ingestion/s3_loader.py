"""
s3_loader.py
Loads CMS SynPUF CSV files into AWS S3 raw zone.
"""

import boto3
import os
import yaml
from pathlib import Path
from loguru import logger

# SynPUF filenames for Sample 1
SYNPUF_FILES = {
    "beneficiary": "DE1_0_2008_Beneficiary_Summary_File_Sample_1.csv",
    "inpatient":   "DE1_0_2008_to_2010_Inpatient_Claims_Sample_1.csv",
    "outpatient":  "DE1_0_2008_to_2010_Outpatient_Claims_Sample_1.csv",
    "carrier_a":   "DE1_0_2008_to_2010_Carrier_Claims_Sample_1A.csv",
    "carrier_b":   "DE1_0_2008_to_2010_Carrier_Claims_Sample_1B.csv",
}


def load_config(config_path: str = "configs/pipeline_config.yaml") -> dict:
    with open(config_path) as f:
        return yaml.safe_load(f)


def upload_to_s3(local_dir: str, config: dict) -> None:
    """
    Uploads all SynPUF CSV files from local_dir to S3 raw zone.

    Args:
        local_dir: Local directory containing downloaded SynPUF files.
        config: Pipeline configuration dict.
    """
    s3 = boto3.client("s3", region_name=config["aws"]["region"])
    bucket = config["aws"]["s3_bucket"]
    prefix = config["aws"]["s3_prefix"]["raw"]

    for file_type, filename in SYNPUF_FILES.items():
        local_path = Path(local_dir) / filename
        if not local_path.exists():
            logger.warning(f"File not found locally, skipping: {filename}")
            continue

        s3_key = f"{prefix}{filename}"
        logger.info(f"Uploading {filename} → s3://{bucket}/{s3_key}")
        s3.upload_file(str(local_path), bucket, s3_key)
        logger.info(f"✅ Uploaded {file_type}: {filename}")


def verify_s3_uploads(config: dict) -> dict:
    """
    Verifies all expected files exist in S3.

    Returns:
        Dict of {file_type: exists (bool)}
    """
    s3 = boto3.client("s3", region_name=config["aws"]["region"])
    bucket = config["aws"]["s3_bucket"]
    prefix = config["aws"]["s3_prefix"]["raw"]

    status = {}
    for file_type, filename in SYNPUF_FILES.items():
        s3_key = f"{prefix}{filename}"
        try:
            s3.head_object(Bucket=bucket, Key=s3_key)
            status[file_type] = True
            logger.info(f"✅ Verified: {s3_key}")
        except s3.exceptions.ClientError:
            status[file_type] = False
            logger.error(f"❌ Missing: {s3_key}")

    return status


if __name__ == "__main__":
    config = load_config()
    local_data_dir = "data/raw"

    logger.info("=== Starting S3 Upload: CMS SynPUF Files ===")
    upload_to_s3(local_data_dir, config)

    logger.info("=== Verifying Uploads ===")
    status = verify_s3_uploads(config)
    missing = [k for k, v in status.items() if not v]
    if missing:
        logger.error(f"Missing files: {missing}")
    else:
        logger.info("All files uploaded successfully ✅")
