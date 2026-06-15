"""
logger.py
Centralised logging using loguru.
"""

import sys
from loguru import logger
import yaml


def setup_logger(config_path: str = "configs/pipeline_config.yaml") -> None:
    """Configure loguru logger from pipeline config."""
    try:
        with open(config_path) as f:
            config = yaml.safe_load(f)
        level = config.get("logging", {}).get("level", "INFO")
        log_path = config.get("logging", {}).get("log_path", "/tmp/pipeline_logs/")
    except FileNotFoundError:
        level = "INFO"
        log_path = "/tmp/pipeline_logs/"

    logger.remove()
    logger.add(sys.stdout, level=level, format="<green>{time:YYYY-MM-DD HH:mm:ss}</green> | <level>{level}</level> | {message}")
    logger.add(f"{log_path}/pipeline_{{time}}.log", level=level, rotation="100 MB", retention="7 days")


setup_logger()
