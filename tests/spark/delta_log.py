"""Reproduce log cleanup on a local Delta test table after its sixth commit."""

from pathlib import Path
from urllib.parse import urlparse


def expire_through_version_two(spark, source):
    detail = spark.sql(f"DESCRIBE DETAIL {source.quoted}").first()
    location = urlparse(detail["location"])
    assert location.scheme == "file" and source.catalog == "spark_catalog"
    log = Path(location.path) / "_delta_log"
    assert any(log.glob(f"{6:020d}.checkpoint*"))

    for path in log.iterdir():
        version = path.name.split(".")[0]
        if version.isdigit() and int(version) <= 2 and path.suffix in (".json", ".crc"):
            path.unlink()
