# Cloud Diabetes Analytics

## Run locally in PowerShell

Use Python 3.11 and JDK 21. These paths match the existing machine. Run the install line when setting up the environment or changing dependencies.

```powershell
Set-Location 'C:\Users\01\Desktop\2027\cloud\project'
$env:JAVA_HOME = 'C:\Program Files\Java\jdk-21.0.11'
$env:Path = "$env:JAVA_HOME\bin;$env:Path"
.\.venv\Scripts\python.exe -m pip install --no-cache-dir -r requirements.txt
.\.venv\Scripts\python.exe -m streamlit run .\app\app.py
```

Open the local URL printed by Streamlit. To run the integration tests in the same environment, use `.\.venv\Scripts\python.exe -m unittest discover -s tests -v`.

## Workflow

1. In **Dataset Management**, load the 2008 Beneficiary samples together or upload a CSV with headers, a JSON array, newline-delimited JSON, or a Parquet file. Use flat records with named columns. Spark reads the schema and displays up to five rows.
2. **Data Preparation** profiles every row. Choose cleaning options and select **Apply cleaning**. The original files are read-only. Check the number of rows remaining, especially when a column such as `BENE_DEATH_DT` often has no value.
3. In **Analytics**, choose a task and submit it. For example, count by `SP_DIABETES` or calculate the Pearson correlation between `MEDREIMB_IP` and `MEDREIMB_OP`. Regression uses a seeded training and test split. K-Means uses feature values in their original units.
4. **Jobs Monitoring** refreshes every three seconds. **Results & Benchmarking** shows completed results and offers CSV or JSON downloads. The dashboard summarizes the same history.

Without global missing-row removal, regression, correlation and clustering omit incomplete rows only for the selected columns. Count includes all rows. Average ignores missing values in its numeric column. Nulls, blank strings and non-finite numbers count as missing during preparation.

The app runs one queue per server and saves uploads, job history and results under `.analytics/`. Use one server per project directory. Its history is shared across browser sessions. Keep the directory on persistent storage and restrict access to trusted users. After a restart, unfinished jobs are marked failed and completed results remain available.

## Benchmarks

Select completed jobs under **Results & Benchmarking → Benchmarking**. Each configuration runs the saved input, cleaning and analysis settings one to three times. The default is three. The app measures the complete task from reading through local result creation, excluding Spark startup, queue time and cloud upload. The separate duration in job history includes startup and upload.

The table uses successful runs from the same batch and original job. Speedup is the one-worker mean divided by the current mean. Efficiency is speedup divided by worker count, expressed as a percentage. Local mode varies Spark threads on one computer using `local[1]`, `local[2]`, `local[4]` and `local[8]`. Local timing cannot establish multi-host performance. Repeated trials may benefit from warmed caches and the JVM.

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

The driver copies inputs to `inputs/<dataset-id>/`, reads those objects through Spark and uploads results to `results/<job-id>/`. A failed upload fails the operation. For the full benchmark provide eight distinct worker hosts with one available executor core per host. The app requests one core per executor and verifies the allocated host count before and after each task. An allocation mismatch fails the job and excludes it from the averages.

No cloud resources are provisioned by the app. To return to local mode, start a fresh PowerShell session without the cloud variables.
