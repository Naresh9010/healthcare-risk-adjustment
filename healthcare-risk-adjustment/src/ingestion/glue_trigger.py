"""
glue_trigger.py
Triggers AWS Glue crawler to catalogue raw SynPUF files in S3.
"""

import boto3
import time
import yaml
from loguru import logger


def load_config(config_path: str = "configs/pipeline_config.yaml") -> dict:
    with open(config_path) as f:
        return yaml.safe_load(f)


def trigger_glue_crawler(config: dict) -> None:
    """
    Starts the AWS Glue crawler and waits for completion.

    Args:
        config: Pipeline configuration dict.
    """
    glue = boto3.client("glue", region_name=config["aws"]["region"])
    crawler_name = config["aws"]["glue_crawler_name"]

    logger.info(f"Starting Glue crawler: {crawler_name}")
    glue.start_crawler(Name=crawler_name)

    # Poll until crawler finishes
    while True:
        response = glue.get_crawler(Name=crawler_name)
        state = response["Crawler"]["State"]
        logger.info(f"Crawler state: {state}")

        if state == "READY":
            last_crawl = response["Crawler"].get("LastCrawl", {})
            status = last_crawl.get("Status", "UNKNOWN")
            if status == "SUCCEEDED":
                logger.info(f"✅ Crawler completed successfully. Tables catalogued.")
            else:
                logger.error(f"❌ Crawler finished with status: {status}")
                logger.error(f"Error: {last_crawl.get('ErrorMessage', 'No error message')}")
            break

        time.sleep(15)


if __name__ == "__main__":
    config = load_config()
    logger.info("=== Triggering AWS Glue Crawler ===")
    trigger_glue_crawler(config)
