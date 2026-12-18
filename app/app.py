import csv
import json
from itertools import islice
from pathlib import Path
import sys

# Locate the sibling backend package when launched through Streamlit.
ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pandas as pd

import streamlit as st

from backend import runtime
from backend.jobs import JobQueue, benchmark_summary, error_message
from backend.preparation import load_dataset, prepare_dataset, profile_dataset

st.set_page_config(page_title="Cloud Diabetes Analytics", page_icon="📊",
                   layout="wide", initial_sidebar_state="expanded")

st.markdown("""
<style>
[data-testid="stAppViewContainer"] .main .block-container,
[data-testid="stMainBlockContainer"] {max-width: 1350px; padding-top: 2rem; padding-bottom: 3rem;}
[data-testid="stSidebar"] {border-right: 1px solid rgba(120,146,163,.22);}
[data-testid="stSidebar"] h2 {font-size: 1.35rem; letter-spacing: -.03em;}
[data-testid="stMetric"] {border: 1px solid rgba(120,146,163,.28); border-radius: 14px;
    padding: 16px; min-height: 115px;}
[data-testid="stMetricValue"] {font-weight: 650; letter-spacing: -.04em;}
[data-testid="stMetricLabel"] {font-weight: 550; }
[data-testid="stDataFrame"] {border-radius: 10px; }
h1 {letter-spacing: -.045em; font-size: 2.25rem !important;}
h2,h3 {letter-spacing: -.025em;}
[data-testid="stButton"] button, [data-testid="stDownloadButton"] button {border-radius: 9px;}
</style>
""", unsafe_allow_html=True)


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


STATUS_ICON = {"Queued": "🟡 Queued", "Running": "🔵 Running",
               "Completed": "🟢 Completed", "Failed": "🔴 Failed"}

def header(title, description):
    st.title(title)
    st.caption(description)

def status_counts(history):
    return {status: sum(j["status"] == status for j in history)
            for status in STATUS_ICON}

def compact_jobs(history):
    return pd.DataFrame([
        {"Job ID": j["job_id"][:8], "Dataset": j["dataset"],
         "Analysis": j["analysis"], "Status": STATUS_ICON.get(j["status"], j["status"]),
         "Mode": j["mode"], "Duration (s)": j["duration"],
         "Submitted (UTC)": j["created_at"]} for j in history
    ])

def empty_dataset():
    st.info("Start by loading a dataset in Dataset Management.")
    st.page_link(dataset_page, label="Open Dataset Management", icon="📁")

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
    header("Dashboard", "A single view of your distributed data processing workflow.")
    job_list = queue.history()
    counts = status_counts(job_list)
    st.caption(f"Execution environment: {mode}")
    cards = st.columns(5)
    for card, label, value in zip(cards,
        ("Total jobs", "Queued", "Running", "Completed", "Failed"),
        (len(job_list), counts["Queued"], counts["Running"], counts["Completed"], counts["Failed"])):
        card.metric(label, value)

    left, right = st.columns([3, 2])
    with left:
        with st.container(border=True):
            st.subheader("Recent activity")
            if job_list:
                st.dataframe(compact_jobs(job_list[:5]), hide_index=True,
                             column_config={"Duration (s)": st.column_config.NumberColumn(format="%.2f")})
            else:
                st.info("No jobs submitted yet. Results will appear as you run analyses.")
            st.page_link(jobs_page, label="View all jobs", icon="📋")
    with right:
        with st.container(border=True):
            st.subheader("Job status")
            if job_list:
                st.bar_chart(pd.DataFrame({"Status": list(counts),
                                           "Jobs": list(counts.values())}).set_index("Status"),
                             color="#168A92", height=230)
            else:
                st.caption("Status breakdown is available once a job is submitted.")
    st.subheader("Data processing workflow")
    a, b, c = st.columns(3)
    with a:
        with st.container(border=True):
            st.markdown("**Load data**")
            st.caption("Upload a file or select CMS beneficiary samples.")
            st.page_link(dataset_page, label="Dataset Management", icon="📁")
    with b:
        with st.container(border=True):
            st.markdown("**Prepare data**")
            st.caption("Inspect columns and clean the full dataset.")
            st.page_link(prep_page, label="Data Preparation", icon="🧹")
    with c:
        with st.container(border=True):
            st.markdown("**Run an analysis**")
            st.caption("Submit a PySpark job and inspect its output.")
            st.page_link(analytics_page, label="Analytics", icon="📈")


def clear_dataset_preview():
    for key in ("source", "dataset_preview", "profile", "cleaning", "cleaned"):
        st.session_state.pop(key, None)


def datasets():
    header("Dataset Management", "Load and inspect a dataset before running Spark analytics.")
    st.caption(f"{mode} · CSV, JSON and Parquet · Analysis uses all rows.")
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
        st.success(f"Dataset ready: {source['name']}")
        a, b, c = st.columns(3)
        a.metric("Format", source["format"].upper())
        b.metric("Columns", len(source["columns"]))
        c.metric("Numeric columns", len(source["numeric"]))
        st.subheader(f"{source['format'].upper()} preview")
        st.dataframe(st.session_state.dataset_preview, hide_index=True)
        st.caption("Showing up to five rows; the full dataset remains available for analysis.")
        st.page_link(prep_page, label="Continue to Data Preparation", icon="🧹")


def preparation():
    header("Data Preparation", "Explore data quality and configure cleaning for downstream analyses.")
    source = st.session_state.get("source")
    if not source:
        empty_dataset()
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
    detail_df = pd.DataFrame(profile["details"])
    statistics_tab, quality_tab = st.tabs(["Column statistics", "Missing values"])
    with statistics_tab:
        st.dataframe(detail_df, hide_index=True)
    with quality_tab:
        if profile["rows"]:
            missing_df = detail_df[["column", "missing"]].copy()
            missing_df["Missing (%)"] = missing_df["missing"] * 100 / profile["rows"]
            missing_df = missing_df.sort_values("Missing (%)", ascending=False)
            st.bar_chart(missing_df.head(15).set_index("column")["Missing (%)"],
                         color="#168A92", height=280)
            st.caption("Up to 15 columns with the highest missing-value percentages.")
            st.dataframe(missing_df, hide_index=True,
                         column_config={"Missing (%)": st.column_config.NumberColumn(format="%.2f")})
        else:
            st.info("This dataset has no rows.")
    st.caption("Distinct counts and numeric summaries exclude nulls, blanks and non-finite values.")

    st.subheader("Cleaning options")
    st.caption("These options apply to all rows in subsequent Spark jobs. Original data is not modified.")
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
        st.page_link(analytics_page, label="Continue to Analytics", icon="📈")
    else:
        st.warning("No rows remain. Change your cleaning options before submitting a job.")


def analytics():
    header("Analytics", "Configure and submit a distributed analysis of the full dataset.")
    st.caption(f"{mode} · Jobs execute in the background.")
    source = st.session_state.get("source")
    if not source:
        empty_dataset()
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
        st.success(f"Submitted job {job_id[:8]}.")
        st.page_link(jobs_page, label="Track this job in Jobs Monitoring", icon="📋")


@st.fragment(run_every=3)
def job_table():
    job_list = queue.history()
    counts = status_counts(job_list)
    cols = st.columns(4)
    for c, (label, count) in zip(cols, counts.items()):
        c.metric(label, count)
    if not job_list:
        st.info("No jobs yet. Submit an analysis to get started.")
        return
    selected = st.multiselect("Filter by status", list(STATUS_ICON),
                              default=list(STATUS_ICON), key="job_status_filter")
    filtered = [j for j in job_list if j["status"] in selected]
    if not filtered:
        st.info("No jobs match the selected statuses.")
        return
    st.dataframe(compact_jobs(filtered), hide_index=True)
    with st.expander("Job details, errors and execution settings"):
        st.dataframe(job_rows(filtered), hide_index=True)
    failed = [j for j in filtered if j["status"] == "Failed"]
    if failed:
        st.subheader("Failed jobs")
        for j in failed[:10]:
            st.error(f"{j['job_id'][:8]} · {j['error'] or 'No error detail recorded.'}")


def jobs():
    header("Jobs Monitoring", "Track queued, running, completed and failed Spark jobs.")
    st.caption("Server history · UTC timestamps · Automatically refreshes every three seconds.")
    job_table()
    st.page_link(results_page, label="View completed results", icon="📊")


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
        if groups:
            chart_df = pd.DataFrame(groups[:20])
            if len(chart_df.columns) == 2:
                dimension, measure = chart_df.columns
                chart_df[measure] = pd.to_numeric(chart_df[measure], errors="coerce")
                chart_df[dimension] = chart_df[dimension].fillna("(missing)").replace("", "(missing)")
                valid = chart_df.dropna(subset=[measure])
                if not valid.empty:
                    st.bar_chart(valid.set_index(dimension)[measure], color="#168A92", height=300)
                    st.caption("Chart shows the first 20 result groups, not necessarily the largest.")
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
            st.subheader("Feature coefficients")
            coefficients = pd.DataFrame(list(result["coefficients"].items()),
                                        columns=["Feature", "Coefficient"])
            st.dataframe(coefficients, hide_index=True)
            if not coefficients.empty:
                st.bar_chart(coefficients.set_index("Feature"), color="#168A92", height=280)
        elif "clusters" in result:
            st.caption(f"Rows: {result['rows']:,} · Training cost: {result['training_cost']:.6g}")
            cluster_df = pd.DataFrame(result["clusters"])
            st.dataframe(cluster_df, hide_index=True)
            if not cluster_df.empty:
                sizes = cluster_df[["cluster", "size"]].copy()
                sizes["cluster"] = sizes["cluster"].map(lambda x: f"Cluster {x}")
                st.bar_chart(sizes.set_index("cluster")["size"], color="#168A92", height=280)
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
        rows = benchmark_summary(history, batch)
        if not rows:
            st.info("Measurements will appear when benchmark runs are recorded.")
            return
        summary = pd.DataFrame(rows)
        st.dataframe(summary, hide_index=True,
                     column_config={"Average (s)": st.column_config.NumberColumn(format="%.3f"),
                                    "Speedup": st.column_config.NumberColumn(format="%.2f"),
                                    "Efficiency (%)": st.column_config.NumberColumn(format="%.1f")})
        st.download_button("Download benchmark CSV", summary.to_csv(index=False),
                           file_name=f"benchmark_{batch[:8]}.csv", mime="text/csv")
        completed_rows = summary[summary["Completed runs"] > 0]
        if completed_rows.empty:
            st.info("Charts will appear after successful runs. No sample timings are invented.")
            return
        worker_column = "Workers" if "Workers" in summary.columns else "Local threads"
        chart_data = completed_rows.copy()
        chart_data["Series"] = chart_data["Analysis"] + " · " + chart_data["Source job"]
        for label, metric in [("Execution time (seconds)", "Average (s)"),
                              ("Speedup (T₁ / Tₙ)", "Speedup"),
                              ("Efficiency (%)", "Efficiency (%)")]:
            st.subheader(label)
            data = chart_data.pivot_table(index=worker_column, columns="Series",
                                          values=metric, aggfunc="first").sort_index()
            if data.empty:
                st.caption("Waiting for a valid measurement or one-worker baseline.")
            else:
                st.line_chart(data, height=260)


def results():
    header("Results & Benchmarking", "Explore completed outputs and measure distributed processing performance.")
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


dashboard_page = st.Page(dashboard, title="Dashboard", icon="📊", default=True)
dataset_page = st.Page(datasets, title="Dataset Management", icon="📁")
prep_page = st.Page(preparation, title="Data Preparation", icon="🧹")
analytics_page = st.Page(analytics, title="Analytics", icon="📈")
jobs_page = st.Page(jobs, title="Jobs Monitoring", icon="📋")
results_page = st.Page(results, title="Results & Benchmarking", icon="📉")

with st.sidebar:
    st.markdown("## Cloud Diabetes Analytics")
    st.caption("Cloud and Distributed Systems")
    st.divider()
    st.caption("Execution environment")
    st.markdown(f"**{mode}**")
    source = st.session_state.get("source")
    if source:
        st.caption("Active dataset")
        st.write(source["name"])
    else:
        st.caption("No dataset selected")

page = st.navigation([dashboard_page, dataset_page, prep_page, analytics_page,
                      jobs_page, results_page])
page.run()
