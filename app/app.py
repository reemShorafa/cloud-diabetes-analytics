import csv
import json
from html import escape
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
from backend.jobs import JobQueue, benchmark_summary, error_message, save_profile
from backend.preparation import load_dataset, prepare_dataset, profile_dataset

st.set_page_config(page_title="Cloud Diabetes Analytics", page_icon="📊",
                   layout="wide", initial_sidebar_state="expanded")

st.markdown("""
<style>
[data-testid="stMainBlockContainer"], [data-testid="stAppViewContainer"] .main .block-container {
    max-width: 1540px; padding: 4.5rem 2.1rem 3rem;
}
[data-testid="stSidebar"] {border-right:0;background:#102B40}
[data-testid="stSidebar"] [data-testid="stPageLink"] a,
[data-testid="stSidebar"] [data-testid="stPageLink"] button {
    min-height:44px;border-radius:9px;padding:.55rem .7rem;
    color:#E2EEF5;font-size:.91rem;
}
[data-testid="stSidebar"] [data-testid="stPageLink"] a:hover {background:#1B4056;}
[data-testid="stSidebar"] [data-testid="stPageLink"] [aria-current="page"],
[data-testid="stSidebar"] [data-testid="stPageLink"] [data-selected="true"] {
    background:#1B5061;border-left:3px solid #2DD4BF;
}
[data-testid="stSidebar"] [data-testid="stVerticalBlock"] {gap:.3rem;}
.brand {display:flex;align-items:center;gap:.8rem;padding:.5rem 0 1.5rem;}
.brand-icon {width:44px;height:44px;flex:none;border-radius:13px;background:#13A39B;
    display:grid;place-items:center;color:#fff;font:bold 28px sans-serif;}
.brand-name {font-size:1.02rem;line-height:1.2;font-weight:750;color:#fff}
.brand-sub {color:#A8C3D4;font-size:.73rem;margin-top:.3rem;}
.nav-group {color:#A1BCCC;text-transform:uppercase;font-size:.67rem;font-weight:700;
    letter-spacing:.08em;margin:.6rem .65rem .25rem;}
.nav-context {border-top:1px solid #315365;padding:.9rem .65rem 0;color:#DDEBF1;
    font-size:.84rem;overflow-wrap:anywhere;}
.nav-context small {color:#A8C3D4;display:block;margin:.75rem 0 .25rem;}
.page-heading {display:flex;justify-content:space-between;align-items:center;gap:1.25rem;
    padding:0 0 .8rem;flex-wrap:wrap;}
.page-heading h1 {font-size:2.05rem!important;font-weight:760;letter-spacing:-.05em;padding:0;margin:0;color:#102B40;}
.page-heading p {font-size:.93rem;color:#667C8E;margin:.45rem 0 0;line-height:1.5;}
.mode-pill {display:flex;align-items:center;gap:.45rem;border:1px solid #D6E6E7;background:#EFF9F7;
    padding:.55rem .78rem;border-radius:8px;color:#0B766F;font-size:.77rem;font-weight:650;white-space:nowrap;}
.mode-dot {width:8px;height:8px;display:inline-block;border-radius:50%;background:#139E87;flex:none;}
.kpis {display:grid;grid-template-columns:repeat(auto-fit,minmax(145px,1fr));gap:14px;margin:6px 0 5px;}
.kpi {background:white;border:1px solid #DFE6ED;border-radius:13px;padding:18px;box-shadow:0 2px 5px #102B4008;}
.kpi-top {display:flex;justify-content:space-between;align-items:center;gap:8px;}
.kpi-label {font-size:.85rem;font-weight:550;color:#647789;}
.kpi-symbol {display:grid;place-items:center;flex:none;width:34px;height:34px;border-radius:9px;
    font-size:1.16rem;font-weight:700;color:var(--kpi-color);background:var(--kpi-bg);}
.kpi-number {font-size:2.25rem;letter-spacing:-.06em;font-weight:750;color:#102B40;line-height:1.15;margin-top:12px;font-variant-numeric:tabular-nums;}
.panel {background:white;border:1px solid #DFE6ED;border-radius:14px;padding:20px;min-height:308px;box-shadow:0 2px 5px #102B4008;}
.panel h2 {font-size:1.12rem!important;font-weight:690;letter-spacing:-.025em;color:#102B40;padding:0;margin:0 0 .3rem}
.panel .subtitle {color:#768A9B;font-size:.8rem;margin:0 0 1rem;}
.activity-table {width:100%;border-collapse:collapse;font-size:.82rem;text-align:left;min-width:420px}
.activity-table th {background:#F5F8FB;color:#64798B;font-weight:600;padding:10px 8px;white-space:nowrap;}
.activity-table td {padding:11px 8px;border-bottom:1px solid #EBF0F4;color:#243F51;vertical-align:middle;}
.activity-table td:nth-child(2) {max-width:170px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;}
.activity-table td:last-child {white-space:nowrap;text-align:right;font-variant-numeric:tabular-nums;}
.activity-table th:last-child {text-align:right;}
.activity-scroll {overflow:auto;}
.status-pill {display:inline-flex;align-items:center;gap:5px;border-radius:6px;padding:.24rem .45rem;color:var(--sc);background:var(--sb);font-weight:600;white-space:nowrap;font-size:.73rem;}
.status-pill i, .legend-dot {width:7px;height:7px;background:var(--sc);border-radius:50%;display:inline-block;flex:none}
.donut {width:144px;height:144px;margin:.15rem auto 1rem;border-radius:50%;display:grid;place-items:center;background:var(--ring);}
.donut-hole {width:108px;height:108px;border-radius:50%;background:white;display:flex;align-items:center;justify-content:center;flex-direction:column;}
.donut-value {font-size:1.8rem;line-height:1;font-weight:750;color:#102B40;}
.donut-caption {font-size:.72rem;margin-top:5px;color:#768A9B;}
.status-legend {display:grid;grid-template-columns:1fr 1fr;gap:10px 16px;}
.legend-item {display:flex;align-items:center;gap:7px;font-size:.78rem;color:#667C8E;}
.legend-count {margin-left:auto;font-weight:650;color:#102B40;font-variant-numeric:tabular-nums;}
.workflow-heading {font-size:1.2rem;font-weight:680;color:#102B40;letter-spacing:-.02em;margin:.7rem 0 .1rem;}
.workflow-icon {display:grid;place-items:center;width:36px;height:36px;border-radius:9px;background:#E6F5F3;color:#087F83;font-size:1.1rem;font-weight:bold;margin:0 0 .3rem;}
[data-testid="stMetric"] {background:#fff;border:1px solid #DFE6ED;border-radius:13px;padding:17px;box-shadow:0 2px 5px #102B4008;}
[data-testid="stMetricValue"] {font-weight:720;letter-spacing:-.045em;color:#102B40;}
[data-testid="stDataFrame"] {border-radius:10px;}
[data-testid="stButton"] button,[data-testid="stFormSubmitButton"] button,[data-testid="stDownloadButton"] button {min-height:42px;border-radius:9px;font-weight:600;}
/* Shared visual language for data, analysis and benchmark pages. */
.context-strip {background:#FFFFFF;border:1px solid #DFE6ED;border-radius:12px;padding:16px 18px;
    margin:4px 0 14px;display:flex;gap:12px;align-items:center;flex-wrap:wrap;}
.context-icon {width:38px;height:38px;display:grid;place-items:center;background:#E2F4F2;
    color:#087F83;border-radius:10px;flex:none;font-size:20px;font-weight:700;}
.context-label {font-size:.74rem;color:#647789;margin-bottom:3px;}
.context-value {font-size:.98rem;font-weight:650;color:#102B40;overflow-wrap:anywhere;}
.context-meta {margin-left:auto;display:flex;gap:7px;flex-wrap:wrap;}
.context-chip {background:#F2F6F9;border:1px solid #E1E8EF;border-radius:7px;padding:6px 10px;
    font-size:.76rem;color:#38566B;font-weight:600;}
.section-title {font-size:1.15rem;font-weight:700;color:#102B40;margin:.6rem 0 .15rem;letter-spacing:-.02em;}
.info-card {background:#fff;border:1px solid #DFE6ED;border-radius:12px;padding:18px;margin-bottom:.5rem;}
.info-card h3 {font-size:1.02rem!important;color:#102B40;margin:0 0 .4rem;padding:0;}
.info-card p {font-size:.85rem;color:#647789;margin:.35rem 0;line-height:1.5;}
.info-card strong {color:#102B40;}
.algorithm-info {background:#ECF7F5;border:1px solid #CBE6E2;border-left:4px solid #087F83;
    padding:14px 17px;border-radius:10px;margin:.5rem 0 1rem;}
.algorithm-info strong {color:#075B60;font-size:.95rem;}
.algorithm-info p {color:#395B65;font-size:.84rem;margin:.35rem 0 0;}
.pipeline {display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;margin:4px 0 8px;}
.pipe-stage {background:#fff;border:1px solid #DFE6ED;border-radius:12px;padding:14px;}
.pipe-stage b {display:block;color:#102B40;font-size:.85rem;margin-bottom:6px;}
.pipe-stage span {color:#647789;font-size:.76rem;overflow-wrap:anywhere;}
.pipe-stage .pipe-status {display:inline-block;background:#EFF8F6;color:#087F83;border-radius:5px;padding:3px 7px;font-weight:600;margin-top:7px;}
[data-testid="stRadio"] [role="radiogroup"] {gap:10px;flex-wrap:wrap;}
[data-testid="stRadio"] [role="radiogroup"] label {border:1px solid #DFE6ED;background:white;
    padding:10px 14px;border-radius:9px;min-height:42px;}
[data-testid="stRadio"] [role="radiogroup"] label:has(input:checked) {border-color:#087F83;background:#EAF7F5;}
[data-testid="stFileUploaderDropzone"] {background:#FFFFFF;border:1px dashed #9CBEC1;border-radius:12px;}
[data-testid="stTabs"] [role="tablist"] {gap:16px;}
[data-testid="stTabs"] [role="tab"] {font-weight:600;}
[data-testid="stDataFrame"] {background:white;}
@media(min-width:1000px) {.panel {min-height:400px;} .donut {margin:1.5rem auto;}}
@media(max-width:750px) {.pipeline {grid-template-columns:repeat(2,minmax(0,1fr));}
.context-meta {margin-left:0;}}
@media(max-width:750px) {
 [data-testid="stMainBlockContainer"] {padding:4rem 1rem 2rem;}
 .kpis {grid-template-columns:repeat(2,minmax(0,1fr))}
 .kpi:last-child {grid-column:span 2}
 .status-legend {grid-template-columns:1fr;}
}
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
    st.markdown(
        f'<div class="page-heading"><div><h1>{escape(title)}</h1>'
        f'<p>{escape(description)}</p></div>'
        f'<div class="mode-pill"><span class="mode-dot"></span>{escape(mode)}</div></div>',
        unsafe_allow_html=True,
    )

def dataset_context(source):
    if not source:
        return
    fmt = escape(str(source.get("format", "")).upper())
    name = escape(str(source["name"]))
    count = len(source["columns"])
    numeric = len(source["numeric"])
    st.markdown(
        f'<div class="context-strip"><div class="context-icon">▤</div>'
        f'<div><div class="context-label">Active dataset</div><div class="context-value">{name}</div></div>'
        f'<div class="context-meta"><span class="context-chip">{fmt}</span>'
        f'<span class="context-chip">{count:,} columns</span>'
        f'<span class="context-chip">{numeric:,} numeric</span></div></div>',
        unsafe_allow_html=True,
    )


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


STATUS_COLORS = {
    "Queued": ("#B77917", "#FFF4DC"),
    "Running": ("#2563EB", "#E9F0FF"),
    "Completed": ("#0A9675", "#E4F6EF"),
    "Failed": ("#DC4658", "#FDECEF"),
}


def dashboard():
    header("Dashboard", "Monitor the data pipeline, Spark execution and analytical results.")
    job_list = queue.history()
    counts = status_counts(job_list)
    total = len(job_list)
    items = [
        ("Total jobs", total, "#087F83", "#E2F4F2", "▤"),
        ("Queued", counts["Queued"], *STATUS_COLORS["Queued"], "◷"),
        ("Running", counts["Running"], *STATUS_COLORS["Running"], "▶"),
        ("Completed", counts["Completed"], *STATUS_COLORS["Completed"], "✓"),
        ("Failed", counts["Failed"], *STATUS_COLORS["Failed"], "×"),
    ]
    cards = '<div class="kpis">'
    for label, number, color, bg, symbol in items:
        cards += (f'<div class="kpi"><div class="kpi-top"><span class="kpi-label">{label}</span>'
                  f'<span class="kpi-symbol" style="--kpi-color:{color};--kpi-bg:{bg}">{symbol}</span></div>'
                  f'<div class="kpi-number">{number:,}</div></div>')
    st.markdown(cards + '</div>', unsafe_allow_html=True)

    left, right = st.columns([1.75, 1])
    with left:
        activity = ('<section class="panel"><h2>Recent activity</h2>'
                    '<p class="subtitle">Latest five Spark jobs</p>')
        if job_list:
            activity += ('<div class="activity-scroll"><table class="activity-table">'
                         '<thead><tr><th>Analysis</th><th>Dataset</th><th>Status</th><th>Time (s)</th></tr></thead><tbody>')
            for job in job_list[:5]:
                color, bg = STATUS_COLORS.get(job["status"], ("#647789", "#F4F7FA"))
                duration = job.get("duration")
                value = f"{duration:.2f}" if isinstance(duration, (int, float)) else "—"
                activity += (f'<tr><td>{escape(str(job["analysis"]))}</td>'
                             f'<td title="{escape(str(job["dataset"]), quote=True)}">{escape(str(job["dataset"]))}</td>'
                             f'<td><span class="status-pill" style="--sc:{color};--sb:{bg}"><i></i>'
                             f'{escape(str(job["status"]))}</span></td><td>{value}</td></tr>')
            activity += '</tbody></table></div>'
        else:
            activity += '<p class="subtitle">No jobs yet. Load a dataset to get started.</p>'
        st.markdown(activity + '</section>', unsafe_allow_html=True)
        st.page_link(jobs_page, label="View all jobs", icon=":material/arrow_forward:")
    with right:
        if total:
            stops, offset = [], 0
            for status in ("Completed", "Running", "Queued", "Failed"):
                fraction = counts[status] / total * 100
                if fraction:
                    stops.append(f'{STATUS_COLORS[status][0]} {offset:.5f}% {offset+fraction:.5f}%')
                offset += fraction
            ring = "conic-gradient(" + ", ".join(stops) + ")" if len(stops)>1 else STATUS_COLORS[next(s for s in counts if counts[s])][0]
            percentage = counts["Completed"] / total * 100
        else:
            ring, percentage = "#E6EDF2", 0
        legend = ""
        for status in ("Completed", "Running", "Queued", "Failed"):
            color = STATUS_COLORS[status][0]
            legend += (f'<div class="legend-item"><span class="legend-dot" style="--sc:{color}"></span>'
                       f'{status}<span class="legend-count">{counts[status]:,}</span></div>')
        st.markdown(
            f'<section class="panel"><h2>Job completion</h2><p class="subtitle">All recorded jobs</p>'
            f'<div class="donut" style="--ring:{ring}" role="img" aria-label="{percentage:.0f} percent completed">'
            f'<div class="donut-hole"><span class="donut-value">{percentage:.0f}%</span>'
            f'<span class="donut-caption">Completed</span></div></div><div class="status-legend">{legend}</div></section>',
            unsafe_allow_html=True,
        )
    st.markdown('<div class="workflow-heading">Data processing workflow</div>', unsafe_allow_html=True)
    source = st.session_state.get("source")
    dataset_status = "Loaded" if source else "No active dataset"
    cleaning_status = "Profiled" if "profile" in st.session_state else "Not profiled"
    execution_status = f'{counts["Running"]} running · {counts["Queued"]} queued'
    output_status = f'{counts["Completed"]} completed jobs'
    stages = [("Data input", "CSV / JSON / Parquet", dataset_status),
              ("Preparation", "Spark profile and cleaning", cleaning_status),
              ("Spark execution", mode, execution_status),
              ("Result storage", "Cluster storage" if runtime.STORAGE else "Local files", output_status)]
    pipe = '<div class="pipeline">'
    for label, detail, status in stages:
        pipe += (f'<div class="pipe-stage"><b>{escape(label)}</b><span>{escape(detail)}</span>'
                 f'<br><span class="pipe-status">{escape(status)}</span></div>')
    st.markdown(pipe + '</div>', unsafe_allow_html=True)
    a, b, c = st.columns(3)
    for col, mark, title, description, destination, label, icon in [
        (a, "↑", "Load data", "Upload CSV, JSON or Parquet, or select CMS Outpatient Claims (5 samples).", dataset_page, "Dataset Management", ":material/folder_open:"),
        (b, "✓", "Prepare data", "Inspect quality, remove duplicates and handle missing values.", prep_page, "Data Preparation", ":material/tune:"),
        (c, "↗", "Run analytics", "Configure Spark analyses and review their results.", analytics_page, "Analytics", ":material/insights:"),
    ]:
        with col:
            with st.container(border=True):
                st.markdown(f'<div class="workflow-icon">{mark}</div>', unsafe_allow_html=True)
                st.markdown(f"**{title}**")
                st.caption(description)
                st.page_link(destination, label=label, icon=icon)


def clear_dataset_preview():
    for key in ("source", "dataset_preview", "profile", "profile_path", "profile_error", "cleaning", "cleaned"):
        st.session_state.pop(key, None)


def datasets():
    header("Dataset Management", "Load and inspect a dataset before running Spark analytics.")
    left, right = st.columns([1.65, 1])
    with left:
        with st.container(border=True):
            st.subheader("Upload a dataset")
            uploaded_file = st.file_uploader(
                "Choose a dataset",
                type=["csv", "json", "parquet"],
                key="dataset_upload",
                on_change=clear_dataset_preview,
            )
            st.caption("Preview up to five rows. Spark analyses use the full dataset.")
    with right:
        with st.container(border=True):
            st.subheader("CMS data source")
            st.caption("Load CMS Outpatient Claims (5 samples) from the project data directory.")
            use_samples = st.button("Load CMS Outpatient Claims (5 samples)", type="primary")
            st.caption("CMS DE-SynPUF is synthetic research data.")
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
        dataset_context(source)
        preview_tab, schema_tab = st.tabs(["Data preview", "Column schema"])
        with preview_tab:
            st.dataframe(st.session_state.dataset_preview, hide_index=True)
            st.caption("Showing up to five rows; the full dataset remains available for analysis.")
        with schema_tab:
            schema_rows = []
            for field in source.get("schema", {}).get("fields", []):
                schema_rows.append({"Column": field["name"], "Type": str(field["type"]),
                                    "Numeric": field["name"] in source["numeric"],
                                    "Nullable": field.get("nullable")})
            if schema_rows:
                st.dataframe(schema_rows, hide_index=True)
            else:
                st.info("No schema fields are available.")
        st.page_link(prep_page, label="Continue to Data Preparation", icon=":material/arrow_forward:")


def preparation():
    header("Data Preparation", "Explore data quality and configure cleaning for downstream analyses.")
    source = st.session_state.get("source")
    if not source:
        empty_dataset()
        return
    dataset_context(source)
    if "profile" not in st.session_state:
        try:
            with st.spinner("Computing exact statistics for every column…"), runtime.spark_session() as spark:
                df = load_dataset(spark, source).cache()
                try:
                    st.session_state.profile = profile_dataset(df)
                finally:
                    df.unpersist()
                try:
                    st.session_state.profile_path = save_profile(spark, source, st.session_state.profile)
                except Exception as exc:
                    st.session_state.profile_error = error_message(exc)
        except Exception as exc:
            st.error(error_message(exc))
            return

    if "profile_path" in st.session_state:
        st.caption(f"Profile saved to `{st.session_state.profile_path}`")
    elif "profile_error" in st.session_state:
        st.warning(f"The profile was calculated but could not be saved. {st.session_state.profile_error}")

    profile = st.session_state.profile
    rows, columns, missing, complete = st.columns(4)
    rows.metric("Total rows", f"{profile['rows']:,}")
    columns.metric("Columns", profile["columns"])
    missing.metric("Missing cells", f"{profile['missing_cells']:,}")
    completeness = profile["completeness_pct"]
    complete.metric("Cell completeness", f"{completeness:.1f}%" if completeness is not None else "N/A")
    detail_df = pd.DataFrame(profile["details"])
    missing_pct = detail_df.pop("missing_pct")
    statistics_tab, quality_tab = st.tabs(["Column statistics", "Missing values"])
    with statistics_tab:
        st.dataframe(detail_df, hide_index=True)
    with quality_tab:
        if profile["rows"]:
            missing_df = detail_df[["column", "missing"]].copy()
            missing_df["Missing (%)"] = missing_pct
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
    before, removed, after, retention = st.columns(4)
    before.metric("Before", f"{profile['rows']:,}")
    removed.metric("Removed", f"{profile['rows'] - count:,}")
    after.metric("After", f"{count:,}")
    retention.metric("Rows retained", f"{count * 100 / profile['rows']:.1f}%" if profile["rows"] else "N/A")
    if profile["rows"]:
        st.progress(min(1.0, max(0.0, count / profile["rows"])))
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
    dataset_context(source)
    cleaning = st.session_state.cleaning
    if any(cleaning.values()):
        st.caption(f"Using {st.session_state.cleaned[0]:,} rows after cleaning.")
    methods = {
        "Supervised Learning": ("Linear regression", "Estimate a numeric target from selected features."),
        "Unsupervised Learning": ("K-Means clustering", "Group records by similarity of numeric features."),
        "Statistical Analysis": ("Pearson correlation", "Measure the linear relationship between two numeric variables."),
        "Aggregation": ("Aggregation", "Group records and calculate counts or averages."),
    }
    analysis_type = st.radio("Choose an analysis", list(methods),
                             format_func=lambda item: methods[item][0], horizontal=True)
    method_title, method_description = methods[analysis_type]
    st.markdown(f'<div class="algorithm-info"><strong>{method_title}</strong><p>{method_description}</p></div>',
                unsafe_allow_html=True)
    st.subheader("Configure analysis")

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
    filter_col, search_col = st.columns([1.2, 1])
    with filter_col:
        selected = st.multiselect("Filter by status", list(STATUS_ICON),
                                  default=list(STATUS_ICON), key="job_status_filter")
    with search_col:
        search = st.text_input("Search jobs", placeholder="Job ID, dataset or analysis",
                               key="job_search").strip().lower()
    filtered = [j for j in job_list if j["status"] in selected and
                (not search or any(search in str(j.get(key, "")).lower()
                                   for key in ("job_id", "dataset", "analysis")))]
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
    st.markdown(
        f'<div class="context-strip"><div class="context-icon">✓</div>'
        f'<div><div class="context-label">Completed analysis · {escape(job["job_id"][:8])}</div>'
        f'<div class="context-value">{escape(job["analysis"])} · {escape(job["dataset"])}</div></div>'
        f'<div class="context-meta"><span class="context-chip">{escape(job["mode"])}</span>'
        f'<span class="context-chip">{job["duration"]:.3f} s</span></div></div>',
        unsafe_allow_html=True,
    )
    with st.expander("Execution details and analysis settings"):
        st.write("Output", job["output"])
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
            rmse, r2, train, test = st.columns(4)
            rmse.metric("RMSE", f"{result['rmse']:.6g}")
            r2.metric("R²", "Undefined" if result["r2"] is None else f"{result['r2']:.6g}")
            train.metric("Training rows", f"{result['training_rows']:,}")
            test.metric("Test rows", f"{result['test_rows']:,}")
            st.write("Intercept", result["intercept"])
            st.subheader("Feature coefficients")
            coefficients = pd.DataFrame(list(result["coefficients"].items()),
                                        columns=["Feature", "Coefficient"])
            st.dataframe(coefficients, hide_index=True)
            if not coefficients.empty:
                st.bar_chart(coefficients.set_index("Feature"), color="#168A92", height=280)
        elif "clusters" in result:
            rows, clusters, cost = st.columns(3)
            rows.metric("Rows", f"{result['rows']:,}")
            clusters.metric("Clusters", len(result["clusters"]))
            cost.metric("Training cost", f"{result['training_cost']:.6g}")
            cluster_df = pd.DataFrame(result["clusters"])
            st.dataframe(cluster_df, hide_index=True)
            if not cluster_df.empty:
                sizes = cluster_df[["cluster", "size"]].copy()
                sizes["cluster"] = sizes["cluster"].map(lambda x: f"Cluster {x}")
                st.bar_chart(sizes.set_index("cluster")["size"], color="#168A92", height=280)
        else:
            score, pairs = st.columns(2)
            score.metric("Pearson correlation", f"{result['correlation']:.6g}")
            pairs.metric("Complete pairs", f"{result['rows']:,}")
            st.caption("Pearson r ranges from -1 to +1. Correlation does not establish causation.")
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
        batch_jobs = [j for j in history if j["benchmark"] and j["benchmark"]["batch"] == batch]
        batch_counts = status_counts(batch_jobs)
        a, b, c, d = st.columns(4)
        a.metric("Scheduled runs", len(batch_jobs))
        b.metric("Completed", batch_counts["Completed"])
        c.metric("Running / queued", batch_counts["Running"] + batch_counts["Queued"])
        d.metric("Failed", batch_counts["Failed"])
        if batch_jobs:
            st.progress(batch_counts["Completed"] / len(batch_jobs))
        st.subheader("Measured performance")
        st.dataframe(summary, hide_index=True,
                     column_config={"Median (s)": st.column_config.NumberColumn(format="%.3f"),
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
        st.caption("Speedup = baseline time / parallel time; efficiency = speedup / workers or local threads × 100%.")
        for label, metric in [("Execution time (seconds)", "Median (s)"),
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

page = st.navigation([dashboard_page, dataset_page, prep_page, analytics_page,
                      jobs_page, results_page], position="hidden")

with st.sidebar:
    st.markdown('<div class="brand"><div class="brand-icon">+</div><div><div class="brand-name">Cloud Diabetes</div><div class="brand-sub">Analytics platform</div></div></div>', unsafe_allow_html=True)
    st.markdown('<div class="nav-group">Workspace</div>', unsafe_allow_html=True)
    st.page_link(dashboard_page, label="Dashboard", icon=":material/dashboard:")
    st.page_link(dataset_page, label="Datasets", icon=":material/folder_open:")
    st.page_link(prep_page, label="Data preparation", icon=":material/tune:")
    st.page_link(analytics_page, label="Analytics", icon=":material/insights:")
    st.markdown('<div class="nav-group">Execution</div>', unsafe_allow_html=True)
    st.page_link(jobs_page, label="Jobs monitoring", icon=":material/list_alt:")
    st.page_link(results_page, label="Results & benchmarks", icon=":material/monitoring:")
    source = st.session_state.get("source")
    dataset = escape(str(source["name"])) if source else "No dataset selected"
    st.markdown(
        f'<div class="nav-context"><small>Execution environment</small><span class="mode-dot"></span> {escape(mode)}'
        f'<small>Active dataset</small>{dataset}</div>',
        unsafe_allow_html=True,
    )

page.run()
