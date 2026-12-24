"""Shared Spark driver and storage for the single-server Streamlit app."""

import json
import os
import sys
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

from pyspark.sql import SparkSession

from backend.preparation import load_dataset, numeric_columns

ROOT = Path(__file__).resolve().parents[1]
STATE = ROOT / ".analytics"
MASTER = os.getenv("CDA_SPARK_MASTER", "").strip()
STORAGE = os.getenv("CDA_STORAGE_URI", "").strip().rstrip("/")
MODE = "Cluster" if MASTER else "Local"
DEFAULT_WORKERS = 1 if MASTER else 2

_lock = threading.Lock()
_session = None
_workers = None


def validate_config():
    if not (MASTER or STORAGE):
        return
    if not MASTER.startswith("spark://") or not STORAGE.startswith(("s3a://", "gs://", "abfss://")):
        raise ValueError("Set both CDA_SPARK_MASTER (spark://host:port) and CDA_STORAGE_URI "
                         "(s3a://, gs:// or abfss://), or unset both for local mode.")


def _start_spark(workers):
    validate_config()
    builder = (SparkSession.builder.appName("Cloud Diabetes Analytics")
               .config("spark.sql.shuffle.partitions", "8")
               .config("spark.sql.files.maxPartitionBytes", "32m")
               .config("spark.ui.showConsoleProgress", "false"))
    if MASTER:
        builder = (builder.master(MASTER)
                   .config("spark.dynamicAllocation.enabled", "false")
                   .config("spark.executor.cores", "1")
                   .config("spark.cores.max", str(workers))
                   .config("spark.executor.instances", str(workers)))
    else:
        os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        builder = builder.master(f"local[{workers}]").config("spark.ui.enabled", "false")
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("ERROR")
    return session


def check_workers(spark, workers, timeout=0):
    sc = spark.sparkContext
    if not MASTER:
        if sc.master != f"local[{workers}]":
            raise RuntimeError("Spark did not start with the requested local thread count.")
        return

    # Only count executor hosts, excluding the driver and co-located executors.
    deadline = time.monotonic() + timeout
    while True:
        jsc = sc._jsc.sc()
        driver = jsc.env().blockManager().blockManagerId().hostPort()
        addresses = jsc.getExecutorMemoryStatus().keysIterator()
        hosts = set()
        while addresses.hasNext():
            address = addresses.next()
            if address != driver:
                hosts.add(address.rsplit(":", 1)[0])
        if len(hosts) == workers:
            return
        if time.monotonic() >= deadline:
            raise RuntimeError(f"Requested {workers} worker hosts but observed {len(hosts)}. "
                               "Check the cluster capacity and executor placement.")
        time.sleep(1)


@contextmanager
def spark_session(workers=DEFAULT_WORKERS):
    global _session, _workers
    # One SparkContext per process. Never switch a master under an active job.
    with _lock:
        if _session is not None and workers != _workers:
            _session.stop()
            _session = None
        if _session is None:
            _session = _start_spark(workers)
            _workers = workers
        check_workers(_session, workers, timeout=60)
        yield _session


def store_file(spark, path, key, *, s3_only=False):
    if not STORAGE or (s3_only and not STORAGE.startswith("s3a://")):
        return path.resolve().as_uri()
    destination = f"{STORAGE}/{key}"
    sc = spark.sparkContext
    hadoop_path = sc._jvm.org.apache.hadoop.fs.Path
    target = hadoop_path(destination)
    fs = target.getFileSystem(sc._jsc.hadoopConfiguration())
    fs.copyFromLocalFile(False, False, hadoop_path(path.resolve().as_uri()), target)
    return destination


def _multiline_json(path):
    with path.open(encoding="utf-8-sig") as file:
        first = next((line.lstrip() for line in file if line.strip()), "")
    if first.startswith("["):
        return True
    try:
        json.loads(first)
    except ValueError:
        return True
    return False


def preview_rows(df):
    return [row.asDict() for row in df.limit(5).collect()]


def select_dataset(upload=None):
    dataset_id = uuid4().hex
    if upload is None:
        paths = sorted((ROOT / "data_set/raw").glob("*/*Outpatient_Claims_Sample_*.csv"))
        if not paths:
            raise ValueError("No CMS Outpatient Claims CSV samples were found in data_set/raw.")
        name = f"CMS Outpatient Claims ({len(paths)} samples)"
        fmt = "csv"
    else:
        name = Path(upload.name).name
        fmt = Path(name).suffix.lower().lstrip(".")
        if fmt not in ("csv", "json", "parquet") or not upload.size:
            raise ValueError("Upload a nonempty CSV, JSON or Parquet file.")
        path = STATE / "uploads" / f"{dataset_id}.{fmt}"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(upload.getbuffer())
        paths = [path]

    with spark_session() as spark:
        source = {
            "name": name, "id": dataset_id, "format": fmt,
            "multiline": fmt == "json" and _multiline_json(paths[0]),
            "paths": [store_file(spark, p, f"inputs/{dataset_id}/{i}.{fmt}")
                      for i, p in enumerate(paths)],
        }
        df = load_dataset(spark, source)
        preview = preview_rows(df)
        if not preview:
            raise ValueError("The dataset has no data rows.")
        source.update(schema=df.schema.jsonValue(), columns=df.columns, numeric=numeric_columns(df))
        return source, preview
