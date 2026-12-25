# Cloud Diabetes Analytics

A web application for analyzing synthetic Medicare claims with Apache Spark. Users load a dataset, check and clean it, run four analyses, follow the jobs, and compare the performance of 1, 2, 4 and 8 workers. It runs on Amazon EC2 and stores datasets, profiles and results in Amazon S3.

**Tools:** Python 3.11, PySpark 4.0.2 (Spark SQL and MLlib), Streamlit, Java 21, Amazon EC2 and Amazon S3.

## Live site

http://3.209.231.61:8501

The site works only while the EC2 machines are running.

1. Open **Datasets** and select **Load CMS Outpatient Claims (5 samples)**. The data is already on the server, so there is nothing to download.
2. Open **Analytics**, choose an analysis and its columns, and select **Submit job**.
3. Follow the job in **Jobs monitoring**.
4. Open **Results & benchmarks** to see the result and download it.

| Analysis | Method |
|---|---|
| Supervised Learning | Linear Regression |
| Unsupervised Learning | K-Means clustering |
| Statistical Analysis | Pearson correlation |
| Aggregation | Count or average by group |

## Dataset

The data is CMS DE-SynPUF, a synthetic Medicare dataset. It does not describe real patients. The sample dataset has five Outpatient Claims files, about 770 MB and 3,955,790 rows in total.

The files are too large for this repository. To use the sample button on your own computer, download the Outpatient Claims files for samples 1 to 5 from [CMS](https://www.cms.gov/data-research/statistics-trends-and-reports/medicare-claims-synthetic-public-use-files/cms-2008-2010-data-entrepreneurs-synthetic-public-use-file-de-synpuf), unzip them, and place them like this:

```text
data_set/raw/1/DE1_0_2008_to_2010_Outpatient_Claims_Sample_1.csv
data_set/raw/2/DE1_0_2008_to_2010_Outpatient_Claims_Sample_2.csv
...
```

You can also run the app without these files and upload your own CSV, JSON or Parquet file.

## Run locally

Install Python 3.11, JDK 21 and Git, and set `JAVA_HOME` to the JDK folder.

Windows PowerShell:

```powershell
git clone https://github.com/reemShorafa/cloud-diabetes-analytics.git
cd cloud-diabetes-analytics
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe -m streamlit run app/app.py
```

Linux or macOS:

```bash
git clone https://github.com/reemShorafa/cloud-diabetes-analytics.git
cd cloud-diabetes-analytics
python3.11 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m streamlit run app/app.py
```

Open the local URL printed by Streamlit. To run the tests, replace `streamlit run app/app.py` with `unittest discover -s tests -v`.

## Workflow

1. In **Dataset Management**, load **CMS Outpatient Claims (5 samples)** from `data_set/raw/*/*Outpatient_Claims_Sample_*.csv` or upload a CSV with headers, a JSON array, newline-delimited JSON, or a Parquet file. Use flat records with named columns. Spark reads the schema and displays up to five rows.
2. **Data Preparation** profiles every row and shows the saved JSON path. Choose cleaning options and select **Apply cleaning**. The original files are read-only. Check how many rows remain after dropping missing values, especially for sparse procedure codes.
3. In **Analytics**, choose a task and submit it. For example, count claims by `PRVDR_NUM` or calculate the Pearson correlation between `CLM_PMT_AMT` and `NCH_BENE_PTB_COINSRNC_AMT`. Regression uses a seeded training and test split. K-Means uses feature values in their original units.
4. **Jobs Monitoring** refreshes every three seconds. **Results & Benchmarking** shows completed results and offers CSV or JSON downloads. The dashboard summarizes the same history.

Spark reads CSV files with `multiLine=False` so it can split each file across tasks. Quoted fields containing line breaks are unsupported.

Profiles are saved to `.analytics/profiles/<dataset-id>/profile.json`. When `CDA_STORAGE_URI` starts with `s3a://`, the app also uploads the profile to `profiles/<dataset-id>/profile.json` under that URI. If saving fails, the page still shows the profile with a warning.

Without global missing-row removal, regression, correlation and clustering omit incomplete rows only for the selected columns. Count includes all rows. Average ignores missing values in its numeric column. Nulls, blank strings and non-finite numbers count as missing during preparation.

The app runs one queue per server and saves uploads, job history and results under `.analytics/`. Use one server per project directory. Its history is shared across browser sessions. Keep the directory on persistent storage and restrict access to trusted users. After a restart, unfinished jobs are marked failed and completed results remain available.

## Benchmarks

Select completed jobs under **Results & Benchmarking → Benchmarking**. By default, the benchmark reports the median of 3 runs per configuration. You can choose one to three runs. The app measures the complete task from reading through local result creation, excluding Spark startup, queue time and cloud upload. The separate duration in job history includes startup and upload.

The table uses successful runs from the same batch and original job. Speedup is the one-worker median time divided by the median time for the current worker count. Efficiency is speedup divided by worker count, expressed as a percentage. Local mode varies Spark threads on one computer using `local[1]`, `local[2]`, `local[4]` and `local[8]`. Local timing cannot establish multi-host performance. Repeated trials may benefit from warmed caches and the JVM.

### Measured results

Median task time of 3 runs on the CMS Outpatient Claims data, measured on the AWS cluster below:

| Workers | K-Means (s) | Speedup | Aggregation (s) | Speedup |
|---:|---:|---:|---:|---:|
| 1 | 128.915 | 1.00 | 20.595 | 1.00 |
| 2 | 79.129 | 1.63 | 16.474 | 1.25 |
| 4 | 45.188 | 2.85 | 12.055 | 1.71 |
| 8 | 37.069 | 3.48 | 10.555 | 1.95 |

## AWS deployment

- **Machines:** eight Amazon EC2 `t3.medium` instances (2 vCPU and 4 GB RAM each) form a Spark standalone cluster.
- **First machine:** runs the Spark master, one worker, and the Streamlit site. The Spark driver runs inside the site process (client mode).
- **Other seven machines:** run one Spark worker each. Six of them were created from an Amazon Machine Image (AMI) of the first worker.
- **Storage:** Amazon S3 holds `inputs/`, `profiles/` and `results/`. Job history stays on the disk of the first machine.
- **Startup:** the workers were first started with AWS Systems Manager Run Command. Spark and the site now start automatically when the machines boot.
- **Workers per job:** a normal job uses one worker. The benchmark runs with 1, 2, 4 and 8 workers.

## Cloud configuration

The app defaults to local mode with both `CDA_SPARK_MASTER` and `CDA_STORAGE_URI` unset. Set both variables before starting Streamlit to use a cloud-hosted [Spark standalone cluster](https://spark.apache.org/docs/4.0.2/spark-standalone.html). Run Streamlit as the [client-mode driver](https://spark.apache.org/docs/4.0.2/submitting-applications.html) on a host reachable from the workers over the cluster network. Use compatible Spark and Java versions on the driver and workers.

Replace the example master and bucket below with values from your deployment.

```powershell
$env:CDA_SPARK_MASTER = 'spark://master.example.internal:7077'
$env:CDA_STORAGE_URI = 's3a://your-bucket/diabetes'
$env:PYSPARK_SUBMIT_ARGS = '--packages org.apache.hadoop:hadoop-aws:3.4.1 pyspark-shell'
.\.venv\Scripts\python.exe -m streamlit run .\app\app.py
```

The installed PySpark distribution includes Hadoop 3.4.1. Match [the S3A connector](https://hadoop.apache.org/docs/r3.4.1/hadoop-aws/tools/hadoop-aws/index.html) to the cluster's Hadoop version and omit the package option if the connector is already installed. Configure storage access through the provider on the driver and workers. Keep credentials out of paths and source code. The app also accepts `gs://` or `abfss://` with the corresponding Hadoop connector and credentials.

The driver copies inputs to `inputs/<dataset-id>/`, reads those objects through Spark and uploads results to `results/<job-id>/`. A failed input or result upload fails the operation. For the full benchmark provide eight distinct worker hosts with one available executor core per host. The app requests one core per executor and verifies the allocated host count before and after each task. An allocation mismatch fails the job and excludes it from the medians.

No cloud resources are provisioned by the app. To return to local mode, start a fresh PowerShell session without the cloud variables.
