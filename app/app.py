import csv
import json
from itertools import islice

import streamlit as st

from backend import runtime
from backend.jobs import JobQueue, benchmark_summary, error_message
from backend.preparation import load_dataset, prepare_dataset, profile_dataset

st.set_page_config(page_title="Cloud Diabetes Analytics", layout="wide")


@st.cache_resource
def job_queue():
    return JobQueue()


queue = job_queue()
mode = "Spark cluster" if runtime.MASTER else "Local Spark"
try:
    runtime.validate_config()
except ValueError as exc:
    st.error(str(exc))
    st.stop()


def job_rows(history):
    return [{
        "Job ID": j["job_id"], "Dataset": j["dataset"], "Analysis": j["analysis"],
        "Status": j["status"], "Mode": j["mode"],
        "Workers / local threads": j["workers"],
        "Duration (s)": j["duration"], "Task (s)": j["task_seconds"],
        "Submitted": j["created_at"], "Started": j["started_at"], "Finished": j["completed_at"],
        "Error": j["error"], "Settings": json.dumps(j["config"]),
        "Cleaning": json.dumps(j["cleaning"]), "Output": j["output"],
        "Batch": j["benchmark"]["batch"][:8] if j["benchmark"] else None,
        "Benchmark run": j["benchmark"]["run"] if j["benchmark"] else None,
    } for j in history]


def dashboard():
    st.title("Dashboard")
    job_list = queue.history()
    running = sum(job["status"] == "Running" for job in job_list)
    failed = sum(job["status"] == "Failed" for job in job_list)
    st.caption(f"{mode} · Server history · {running} running · {failed} failed")

    total_column, queued_column, completed_column = st.columns(3)
    total_column.metric("Total jobs", len(job_list))
    queued_column.metric("Queued", sum(j["status"] == "Queued" for j in job_list))
    completed_column.metric("Completed", sum(j["status"] == "Completed" for j in job_list))

    st.subheader("Latest jobs")
    if job_list:
        st.dataframe(job_rows(job_list[:5]), hide_index=True)
    else:
        st.info("No jobs yet. Submit a job from Analytics.")


def clear_dataset_preview():
    for key in ("source", "dataset_preview", "profile", "cleaning", "cleaned"):
        st.session_state.pop(key, None)


def datasets():
    st.title("Dataset Management")
    st.caption(f"{mode} · Preview up to five rows. Analytics uses the full dataset.")
    uploaded_file = st.file_uploader(
        "Choose a dataset",
        type=["csv", "json", "parquet"],
        key="dataset_upload",
        on_change=clear_dataset_preview,
    )
    use_samples = st.button("Load 2008 Beneficiary samples")
    if use_samples or (uploaded_file is not None and "source" not in st.session_state):
        clear_dataset_preview()
        try:
            with st.spinner("Loading the dataset with Spark…"):
                source, preview = runtime.select_dataset(None if use_samples else uploaded_file)
        except Exception as exc:
            st.error(error_message(exc))
            return
        st.session_state.update(source=source, dataset_preview=preview, cleaning={})

    source = st.session_state.get("source")
    if source:
        st.write(f"Selected dataset: {source['name']}")
        st.subheader(f"{source['format'].upper()} preview")
        st.dataframe(st.session_state.dataset_preview, hide_index=True)


def preparation():
    st.title("Data Preparation")
    st.caption("Profile the full dataset and apply cleaning to subsequent jobs.")
    source = st.session_state.get("source")
    if not source:
        st.info("Select a dataset in Dataset Management first.")
        return
    st.write(f"Dataset: {source['name']}")
    if "profile" not in st.session_state:
        try:
            with st.spinner("Computing exact statistics for every column…"), runtime.spark_session() as spark:
                df = load_dataset(spark, source).cache()
                try:
                    st.session_state.profile = profile_dataset(df)
                finally:
                    df.unpersist()
        except Exception as exc:
            st.error(error_message(exc))
            return

    profile = st.session_state.profile
    rows, columns, missing = st.columns(3)
    rows.metric("Total rows", f"{profile['rows']:,}")
    columns.metric("Columns", profile["columns"])
    missing.metric("Missing cells", f"{sum(c['missing'] for c in profile['details']):,}")
    st.dataframe(profile["details"], hide_index=True)
    st.caption("Distinct counts and numeric summaries exclude nulls, blanks and non-finite values.")

    active = st.session_state.cleaning
    with st.form("cleaning_options"):
        remove_duplicates = st.checkbox("Remove duplicate rows", active.get("remove_duplicates", False))
        drop_missing = st.checkbox("Drop rows with missing values", active.get("drop_missing", False))
        apply = st.form_submit_button("Apply cleaning")
    if apply:
        options = dict(remove_duplicates=remove_duplicates, drop_missing=drop_missing)
        try:
            with st.spinner("Cleaning the full dataset…"), runtime.spark_session() as spark:
                cleaned = prepare_dataset(load_dataset(spark, source), **options).cache()
                try:
                    count = cleaned.count()
                    preview = runtime.preview_rows(cleaned)
                finally:
                    cleaned.unpersist()
        except Exception as exc:
            st.error(error_message(exc))
            return
        st.session_state.update(cleaning=options, cleaned=(count, preview))

    count, preview = st.session_state.get("cleaned", (profile["rows"], st.session_state.dataset_preview))
    st.subheader("Cleaning preview")
    st.caption(f"Rows removed: {profile['rows'] - count:,} · Rows remaining: {count:,}")
    if count:
        st.dataframe(preview, hide_index=True)
    else:
        st.warning("No rows remain. Change your cleaning options before submitting a job.")


def analytics():
    st.title("Analytics")
    st.caption(f"{mode} · Jobs run in the background using the full dataset.")
    source = st.session_state.get("source")
    if not source:
        st.info("Select a dataset in Dataset Management first.")
        return
    if "cleaned" in st.session_state and not st.session_state.cleaned[0]:
        st.warning("No rows remain. Change your options in Data Preparation.")
        return

    columns = source["columns"]
    numeric_columns = source["numeric"]
    st.write(f"Dataset: {source['name']}")
    cleaning = st.session_state.cleaning
    if any(cleaning.values()):
        st.caption(f"Using {st.session_state.cleaned[0]:,} rows after cleaning.")
    analysis_type = st.selectbox(
        "Analysis type",
        [
            "Supervised Learning",
            "Unsupervised Learning",
            "Statistical Analysis",
            "Aggregation",
        ],
    )

    if analysis_type == "Aggregation":
        group_column = st.selectbox("Group by", columns)
        operation = st.selectbox("Operation", ["Count", "Average"])
        settings = dict(group_column=group_column, operation=operation)

        if operation == "Average":
            if not numeric_columns:
                st.warning("This dataset has no numeric columns to average.")
                return

            value_column = st.selectbox("Column to average", numeric_columns)
            settings["value_column"] = value_column

    elif analysis_type == "Statistical Analysis":
        if len(numeric_columns) < 2:
            st.warning("Correlation requires at least two numeric columns.")
            return

        st.caption("Pearson correlation uses rows with both numeric values present.")
        first_column = st.selectbox("First numeric column", numeric_columns)
        second_options = [
            column for column in numeric_columns if column != first_column
        ]
        second_column = st.selectbox("Second numeric column", second_options)
        settings = dict(column1=first_column, column2=second_column)

    elif analysis_type == "Supervised Learning":
        if len(numeric_columns) < 2:
            st.warning("Regression requires a numeric target and a numeric feature.")
            return

        st.caption("Linear regression evaluates predictions on a held-out test set.")
        target = st.selectbox("Target column", numeric_columns)
        feature_options = [
            column for column in numeric_columns if column != target
        ]
        features = st.multiselect("Feature columns", feature_options)

        if not features:
            st.info("Select at least one feature.")
            return

        settings = dict(target=target, features=features)

    else:
        if not numeric_columns:
            st.warning("K-Means requires at least one numeric feature.")
            return

        st.caption("K-Means uses the original feature scales. Choose columns with comparable units.")
        features = st.multiselect("Feature columns", numeric_columns)
        if not features:
            st.info("Select at least one numeric feature for K-Means.")
            return

        cluster_count = st.number_input(
            "Number of clusters (K)",
            min_value=2,
            value=2,
        )
        settings = dict(features=features, k=cluster_count)

    if st.button("Submit job", type="primary"):
        job_id = queue.submit(source, analysis_type, settings, cleaning)
        st.success(f"Submitted {job_id}. Open Jobs Monitoring to see its status.")


@st.fragment(run_every=3)
def job_table():
    job_list = queue.history()
    if not job_list:
        st.info("No jobs yet.")
        return
    st.dataframe(job_rows(job_list), hide_index=True)


def jobs():
    st.title("Jobs Monitoring")
    st.caption("Server history · Times in UTC · Refreshes every three seconds.")
    job_table()


def job_label(job):
    label = f"{job['analysis']} · {job['dataset']} · {job['job_id'][:8]}"
    if job["benchmark"]:
        unit = "workers" if job["mode"] == "Cluster" else "threads"
        label += f" · {job['workers']} {unit} · run {job['benchmark']['run']}"
    return label


def show_result(job):
    st.caption(f"{job['mode']} · {job['duration']:.3f} seconds · {job['output']}")
    st.write("Settings", job["config"])
    if any(job["cleaning"].values()):
        st.write("Cleaning", job["cleaning"])
    file = queue.result_file(job)
    if not file.exists():
        st.error("The saved result is no longer available on this server.")
        return

    if file.suffix == ".csv":
        with file.open(encoding="utf-8", newline="") as data:
            groups = list(islice(csv.DictReader(data), 101))
        st.dataframe(groups[:100], hide_index=True)
        if len(groups) > 100:
            st.caption("Showing 100 groups. Download the CSV for all groups.")
    else:
        result = json.loads(file.read_text(encoding="utf-8"))
        if "rmse" in result:
            rmse, r2 = st.columns(2)
            rmse.metric("RMSE", f"{result['rmse']:.6g}")
            r2.metric("R²", "Undefined" if result["r2"] is None else f"{result['r2']:.6g}")
            st.caption(f"Training rows: {result['training_rows']:,} · Test rows: {result['test_rows']:,}")
            st.write("Intercept", result["intercept"])
            st.write("Coefficients", result["coefficients"])
        elif "clusters" in result:
            st.caption(f"Rows: {result['rows']:,} · Training cost: {result['training_cost']:.6g}")
            st.dataframe(result["clusters"], hide_index=True)
        else:
            st.metric("Pearson correlation", f"{result['correlation']:.6g}")
            st.caption(f"Complete pairs: {result['rows']:,}")
    st.download_button("Download result", data=file.read_bytes(),
                       file_name=job["job_id"] + file.suffix,
                       mime="text/csv" if file.suffix == ".csv" else "application/json")


def benchmarking(history):
    unit = "worker hosts" if runtime.MASTER else "local threads"
    st.caption(f"{mode} · Repeat completed jobs using 1, 2, 4 and 8 {unit}.")
    if not runtime.MASTER:
        st.info("Local threads run on one computer. Cloud worker measurements require a configured cluster.")
    available = [j for j in history if j["status"] == "Completed"
                 and j["mode"] == runtime.MODE and not j["benchmark"]]
    if available:
        selected = st.multiselect("Jobs to benchmark", available, format_func=job_label)
        runs = st.number_input("Runs per configuration", min_value=1, max_value=3, value=3)
        if st.button("Run benchmarks", disabled=not selected):
            batch = queue.benchmark(selected, runs)
            history = queue.history()
            st.success(f"Submitted benchmark {batch[:8]}. Follow the runs in Jobs Monitoring.")
    else:
        st.info("Complete jobs in Analytics to benchmark their saved configurations.")

    batches = list(dict.fromkeys(j["benchmark"]["batch"] for j in history if j["benchmark"]))
    if batches:
        st.button("Refresh measurements")
        batch = st.selectbox("Benchmark batch", batches, format_func=lambda b: b[:8])
        st.caption("Only completed runs count. Task time includes reading, cleaning, analysis and "
                   "writing the result on the driver. It excludes Spark startup and cloud upload.")
        st.dataframe(benchmark_summary(history, batch), hide_index=True)


def results():
    st.title("Results & Benchmarking")
    results_tab, benchmark_tab = st.tabs(["Results", "Benchmarking"])
    history = queue.history()
    with results_tab:
        completed = [j for j in history if j["status"] == "Completed"]
        if completed:
            completed.sort(key=lambda j: bool(j["benchmark"]))
            job = st.selectbox("Completed job", completed, format_func=job_label)
            show_result(job)
        else:
            st.info("Completed job outputs will appear here.")
    with benchmark_tab:
        benchmarking(history)


page = st.navigation([
    st.Page(dashboard, title="Dashboard", default=True),
    st.Page(datasets, title="Dataset Management"),
    st.Page(preparation, title="Data Preparation"),
    st.Page(analytics, title="Analytics"),
    st.Page(jobs, title="Jobs Monitoring"),
    st.Page(results, title="Results & Benchmarking"),
])
page.run()
