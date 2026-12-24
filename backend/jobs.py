
import csv
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime, timezone
from statistics import median
from time import perf_counter, sleep
from uuid import uuid4

from backend import runtime
from backend.analytics import TASKS
from backend.preparation import load_dataset, prepare_dataset

WORKERS = (1, 2, 4, 8)


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def error_message(exc):
    detail = str(exc)
    if "MALFORMED" in detail or "FAILED_READ_FILE" in detail or "PARQUET" in detail:
        return "Spark could not read the dataset. Check the file format, headers and row values."
    if "JAVA_GATEWAY_EXITED" in detail or "JAVA_HOME" in detail:
        return "Spark could not start. Set JAVA_HOME to your installed JDK 21 directory."
    if isinstance(exc, (ValueError, RuntimeError)):
        return detail[:500]
    if isinstance(exc, OSError):
        return f"Check the dataset path and storage permissions. {detail[:250]}"
    return "Spark could not finish this operation. " + (detail or type(exc).__name__).splitlines()[0][:350]


def save_result(result, path):
    if path.suffix == ".csv":
        with path.open("w", newline="", encoding="utf-8") as file:
            writer = csv.writer(file)
            writer.writerow(result.columns)
            writer.writerows(result.toLocalIterator())
    else:
        path.write_text(json.dumps(result, indent=2, allow_nan=False), encoding="utf-8")


def save_profile(spark, source, profile):
    key = f"profiles/{source['id']}/profile.json"
    path = runtime.STATE / key
    path.parent.mkdir(parents=True, exist_ok=True)
    data = {"dataset": source["name"], "created_at": now(), **profile}
    # Spark decimal minima and maxima need a lossless JSON representation.
    path.write_text(json.dumps(data, indent=2, allow_nan=False, default=str), encoding="utf-8")
    return runtime.store_file(spark, path, key, s3_only=True)


class JobQueue:
    def __init__(self, directory=runtime.STATE / "jobs"):
        self.directory = directory
        directory.mkdir(parents=True, exist_ok=True)
        self._executor = ThreadPoolExecutor(max_workers=1)
        self._lock = threading.Lock()
        self._jobs = {}
        for path in directory.glob("*/job.json"):
            job = json.loads(path.read_text(encoding="utf-8"))
            if job["status"] in ("Queued", "Running"):
                job.update(status="Failed", completed_at=now(), error="Server stopped before completion.")
                self._save(job)
            else:
                self._jobs[job["job_id"]] = job

    def _save(self, job):
        path = self.directory / job["job_id"] / "job.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        temp = path.with_suffix(".tmp")
        temp.write_text(json.dumps(job, indent=2), encoding="utf-8")
        # A Windows reader may briefly hold the existing file open.
        for attempt in range(6):
            try:
                temp.replace(path)
                break
            except PermissionError:
                if attempt == 5:
                    raise
                sleep(0.05 * 2**attempt)
        with self._lock:
            self._jobs[job["job_id"]] = job.copy()

    def history(self):
        with self._lock:
            return sorted(self._jobs.values(), key=lambda j: j["created_at"], reverse=True)

    def submit(self, source, analysis, config, cleaning=None, workers=runtime.DEFAULT_WORKERS,
               benchmark=None):
        if analysis not in TASKS or workers not in WORKERS:
            raise ValueError("Select a supported analysis and worker count.")
        job = {
            "job_id": uuid4().hex, "dataset": source["name"], "source": deepcopy(source),
            "analysis": analysis, "config": deepcopy(config), "cleaning": dict(cleaning or {}),
            "mode": runtime.MODE, "workers": workers, "benchmark": benchmark,
            "status": "Queued", "created_at": now(), "started_at": None,
            "completed_at": None, "error": None, "duration": None, "task_seconds": None,
            "output": None,
        }
        self._save(job)
        self._executor.submit(self._run, job)
        return job["job_id"]

    def _run(self, job):
        start = perf_counter()
        job.update(status="Running", started_at=now())
        try:
            self._save(job)
            with runtime.spark_session(job["workers"]) as spark:
                task_start = perf_counter()
                df = load_dataset(spark, job["source"])
                df = prepare_dataset(df, **job["cleaning"])
                if any(job["cleaning"].values()) and df.isEmpty():
                    raise ValueError("No rows remain. Change the cleaning options.")
                result = TASKS[job["analysis"]](df, **job["config"])
                file = self.result_file(job)
                save_result(result, file)
                job["task_seconds"] = perf_counter() - task_start
                runtime.check_workers(spark, job["workers"])
                job["output"] = runtime.store_file(spark, file, f"results/{job['job_id']}/{file.name}")
            job["status"] = "Completed"
        except Exception as exc:
            job.update(status="Failed", error=error_message(exc))
        finally:
            job.update(completed_at=now(), duration=perf_counter() - start)
            try:
                self._save(job)
            except OSError as exc:
                job.update(status="Failed", error=f"Could not save job history. {exc}")
                with self._lock:
                    self._jobs[job["job_id"]] = job.copy()

    def result_file(self, job):
        filename = "result.csv" if job["analysis"] == "Aggregation" else "result.json"
        return self.directory / job["job_id"] / filename

    def benchmark(self, jobs, runs=3):
        if not jobs or runs not in (1, 2, 3):
            raise ValueError("Choose at least one completed analysis and one to three runs.")
        if any(j["status"] != "Completed" or j["mode"] != runtime.MODE for j in jobs):
            raise ValueError("Only completed jobs in the current execution mode can be repeated.")
        batch = uuid4().hex
        for workers in WORKERS:
            for original in jobs:
                for run in range(1, runs + 1):
                    self.submit(original["source"], original["analysis"], original["config"],
                                original["cleaning"], workers,
                                {"batch": batch, "original": original["job_id"], "run": run})
        return batch


def benchmark_summary(history, batch):
    series = {}
    for job in history:
        info = job["benchmark"]
        if not info or info["batch"] != batch:
            continue
        series.setdefault(info["original"], []).append(job)

    rows = []
    for original, jobs in series.items():
        first = jobs[0]
        baseline = None
        for workers in WORKERS:
            times = [j["task_seconds"] for j in jobs
                     if j["workers"] == workers and j["status"] == "Completed"]
            average = median(times) if times else None
            if workers == 1:
                baseline = average
            speedup = baseline / average if baseline and average else None
            rows.append({
                "Source job": original[:8], "Analysis": first["analysis"],
                "Dataset": first["dataset"], "Mode": first["mode"],
                "Workers" if first["mode"] == "Cluster" else "Local threads": workers,
                "Completed runs": len(times), "Median (s)": average,
                "Speedup": speedup, "Efficiency (%)": 100 * speedup / workers if speedup else None,
            })
    return rows
