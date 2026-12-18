"""Local integration tests. All data and output files are temporary."""

import csv
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

from backend import analytics, runtime
from backend.jobs import JobQueue, benchmark_summary
from backend.preparation import load_dataset, prepare_dataset, profile_dataset


def upload(name, content):
    file = io.BytesIO(content)
    file.name = name
    file.size = len(content)
    return runtime.select_dataset(file)


@unittest.skipIf(runtime.MASTER or runtime.STORAGE, "Run integration tests in local mode")
class SparkTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        self.enterContext(patch.object(runtime, "STATE", self.directory))

    def test_csv_profile_and_cleaning(self):
        source, preview = upload("small.csv", b"g,x.a\nA,1\nA,2\nB,3\nB,4\nB,5\nB,5\nB,\n ,6\n")
        self.assertEqual(len(preview), 5)
        with runtime.spark_session() as spark:
            df = load_dataset(spark, source)
            profile = profile_dataset(df)
            self.assertEqual((profile["rows"], profile["columns"]), (8, 2))
            group, values = profile["details"]
            self.assertEqual((group["missing"], group["distinct"]), (1, 2))
            self.assertEqual((values["missing"], values["distinct"]), (1, 6))
            self.assertEqual((values["min"], values["max"]), (1, 6))
            self.assertAlmostEqual(values["average"], 26 / 7)
            self.assertEqual(prepare_dataset(df, True, True).count(), 5)
            averages = analytics.aggregation_analysis(df, "g", "Average", "x.a")
            self.assertAlmostEqual(dict(averages.collect())["B"], 4.25)
            with self.assertRaises(ValueError):
                analytics.aggregation_analysis(df, "g", "Average", "g")

    def test_json_and_parquet(self):
        rows = [{"x": n, "y": n * 2} for n in range(12)]
        parquet = io.BytesIO()
        pq.write_table(pa.Table.from_pylist(rows), parquet)
        for name, data in [
            ("rows.json", json.dumps(rows).encode()),
            ("lines.json", b"\n".join(json.dumps(r).encode() for r in rows)),
            ("data.parquet", parquet.getvalue()),
        ]:
            with self.subTest(name=name):
                source, preview = upload(name, data)
                self.assertEqual(len(preview), 5)
                with runtime.spark_session() as spark:
                    df = load_dataset(spark, source)
                    result = analytics.correlation_analysis(df, "x", "y")
                    self.assertEqual(result["rows"], 12)
                    self.assertAlmostEqual(result["correlation"], 1)

    def test_mllib_and_invalid_inputs(self):
        with runtime.spark_session() as spark:
            df = spark.range(30).selectExpr("id as x", "2 * id + 3 as y", "1 as fixed")
            fit = analytics.supervised_learning(df, "y", ["x"])
            self.assertEqual(fit["training_rows"] + fit["test_rows"], 30)
            self.assertAlmostEqual(fit["rmse"], 0)
            self.assertAlmostEqual(fit["r2"], 1)
            result = analytics.kmeans_clustering(df, ["x", "y"], 2)
            self.assertEqual(len(result["clusters"]), 2)
            self.assertEqual(sum(c["size"] for c in result["clusters"]), 30)
            with self.assertRaises(ValueError):
                analytics.kmeans_clustering(df, ["fixed"], 2)
            with self.assertRaises(ValueError):
                analytics.correlation_analysis(df, "x", "fixed")
            with self.assertRaises(ValueError):
                analytics.supervised_learning(df, "x", ["x"])

    def test_queue_history_and_benchmark(self):
        source, _ = upload("jobs.csv", b"g,x\na,1\na,1\na,\nb,2\nb,3\nb,4\nb,5\n")
        directory = self.directory / "jobs"
        queue = JobQueue(directory)
        good = queue.submit(source, "Aggregation", dict(group_column="g", operation="Count"),
                            dict(remove_duplicates=True, drop_missing=True))
        bad = queue.submit(source, "Statistical Analysis", dict(column1="x", column2="g"))
        queue._executor.shutdown(wait=True)
        queue = JobQueue(directory)
        history = {j["job_id"]: j for j in queue.history()}
        job = history[good]
        self.assertEqual(job["status"], "Completed", job["error"])
        self.assertTrue(job["created_at"] <= job["started_at"] <= job["completed_at"])
        self.assertGreater(job["duration"], 0)
        with queue.result_file(job).open(encoding="utf-8") as file:
            self.assertEqual(dict(list(csv.reader(file))[1:]), {"a": "1", "b": "4"})
        self.assertEqual(history[bad]["status"], "Failed")
        self.assertIn("numeric", history[bad]["error"])
        batch = queue.benchmark([job], runs=1)
        queue._executor.shutdown(wait=True)
        rows = benchmark_summary(queue.history(), batch)
        self.assertEqual([r["Local threads"] for r in rows], [1, 2, 4, 8])
        for row in rows:
            self.assertEqual(row["Completed runs"], 1)
            self.assertAlmostEqual(row["Speedup"], rows[0]["Average (s)"] / row["Average (s)"])
            self.assertAlmostEqual(row["Efficiency (%)"], row["Speedup"] * 100 / row["Local threads"])
