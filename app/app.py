from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import streamlit as st

st.set_page_config(page_title="Cloud Diabetes Analytics", layout="wide")


def dashboard():
    st.title("Dashboard")
    st.caption("Demo mode · Activity from this browser session.")

    job_list = st.session_state.get("demo_jobs", [])
    queued = sum(job["Status"] == "Queued" for job in job_list)
    completed = sum(job["Status"] == "Completed" for job in job_list)

    total_column, queued_column, completed_column = st.columns(3)
    total_column.metric("Total jobs", len(job_list))
    queued_column.metric("Queued", queued)
    completed_column.metric("Completed", completed)

    st.subheader("Latest jobs")
    if job_list:
        st.dataframe(list(reversed(job_list[-5:])), hide_index=True)
    else:
        st.info("No jobs yet. Submit a demo job from Analytics.")


def clear_dataset_preview():
    st.session_state.pop("dataset_preview", None)
    st.session_state.pop("dataset_name", None)


def datasets():
    st.title("Dataset Management")
    st.caption("Demo mode · Preview up to five rows from CSV, JSON, or Parquet.")

    uploaded_file = st.file_uploader(
        "Choose a dataset",
        type=["csv", "json", "parquet"],
        key="dataset_upload",
        on_change=clear_dataset_preview,
    )

    if uploaded_file is None:
        previous_name = st.session_state.get("dataset_name")
        if previous_name is not None:
            st.info(f"{previous_name} is selected for preparation and analytics.")
        return

    st.write(f"Selected file: {uploaded_file.name}")
    st.write(f"File size: {uploaded_file.size:,} bytes")

    file_type = Path(uploaded_file.name).suffix.lower()

    try:
        uploaded_file.seek(0)

        if file_type == ".csv":
            preview = pd.read_csv(uploaded_file, nrows=5, encoding="utf-8-sig")

        elif file_type == ".json":
            if uploaded_file.size > 5 * 1024 * 1024:
                st.warning("For this local demo, select a JSON file up to 5 MB.")
                return

            preview = pd.read_json(uploaded_file, orient="records").head(5)

        else:
            parquet_file = pq.ParquetFile(uploaded_file)
            batch = next(parquet_file.iter_batches(batch_size=5), None)
            if batch is None:
                st.info("This Parquet file has no data rows.")
                return

            preview = batch.to_pandas()

    except (ValueError, OSError, TypeError):
        st.error("Could not preview this file. Check its format and contents.")
        return

    if preview.empty:
        st.info("This file has no data rows.")
        return

    st.session_state["dataset_preview"] = preview
    st.session_state["dataset_name"] = uploaded_file.name

    st.subheader(f"{file_type[1:].upper()} preview")
    st.dataframe(preview, hide_index=True)


def preparation():
    st.title("Data Preparation")
    st.caption("Demo mode · Cleaning applies only to the preview rows.")

    preview = st.session_state.get("dataset_preview")
    if preview is None:
        st.info("Select a dataset with data rows in Dataset Management first.")
        return

    st.write(f"Dataset: {st.session_state['dataset_name']}")

    rows, columns, missing = st.columns(3)
    rows.metric("Preview rows", len(preview))
    columns.metric("Columns", len(preview.columns))
    missing.metric("Missing cells in preview", int(preview.isna().sum().sum()))

    remove_duplicates = st.checkbox("Remove duplicate rows")
    drop_missing = st.checkbox("Drop rows with missing values")

    cleaned = preview
    if remove_duplicates:
        try:
            cleaned = cleaned.drop_duplicates()
        except TypeError:
            st.warning("Duplicate removal is unavailable for nested values in this preview.")

    if drop_missing:
        cleaned = cleaned.dropna()

    st.subheader("Cleaning preview")
    st.caption(f"Rows removed: {len(preview) - len(cleaned)}")

    if cleaned.empty:
        st.info("No rows remain in this preview with the selected options.")
    else:
        st.dataframe(cleaned, hide_index=True)


def analytics():
    st.title("Analytics")
    st.caption("Demo mode · Jobs are saved for this browser session.")

    dataset_name = st.session_state.get("dataset_name")
    preview = st.session_state.get("dataset_preview")
    if dataset_name is None or preview is None:
        st.info("Select a dataset in Dataset Management first.")
        return

    columns = preview.columns.tolist()
    numeric_columns = preview.select_dtypes(include="number").columns.tolist()

    st.write(f"Dataset: {dataset_name}")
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
        settings = f"Group by {group_column} · Count"

        if operation == "Average":
            if not numeric_columns:
                st.warning("This preview has no numeric columns to average.")
                return

            value_column = st.selectbox("Column to average", numeric_columns)
            settings = f"Group by {group_column} · Average of {value_column}"

    elif analysis_type == "Statistical Analysis":
        if len(numeric_columns) < 2:
            st.warning("Correlation requires at least two numeric columns.")
            return

        first_column = st.selectbox("First numeric column", numeric_columns)
        second_options = [
            column for column in numeric_columns if column != first_column
        ]
        second_column = st.selectbox("Second numeric column", second_options)
        settings = f"Correlation · {first_column} and {second_column}"

    elif analysis_type == "Supervised Learning":
        if len(numeric_columns) < 2:
            st.warning("Regression requires a numeric target and a numeric feature.")
            return

        target = st.selectbox("Target column", numeric_columns)
        feature_options = [
            column for column in numeric_columns if column != target
        ]
        features = st.multiselect("Feature columns", feature_options)

        if not features:
            st.info("Select at least one feature.")
            return

        settings = f"Regression · Target: {target} · Features: {', '.join(features)}"

    else:
        if not numeric_columns:
            st.warning("K-Means requires at least one numeric feature.")
            return

        features = st.multiselect("Feature columns", numeric_columns)
        if not features:
            st.info("Select at least one numeric feature for K-Means.")
            return

        cluster_count = st.number_input(
            "Number of clusters (K)",
            min_value=2,
            value=2,
        )
        settings = f"K-Means · K={cluster_count} · Features: {', '.join(features)}"

    if st.button("Submit job", type="primary"):
        job_list = st.session_state.setdefault("demo_jobs", [])
        job_id = f"DEMO-{len(job_list) + 1:03d}"

        job_list.append({
            "Job ID": job_id,
            "Dataset": dataset_name,
            "Analysis": analysis_type,
            "Settings": settings,
            "Status": "Queued",
        })

        st.success(f"{job_id} queued for the demo. Open Jobs Monitoring to see it.")


def jobs():
    st.title("Jobs Monitoring")
    st.caption("Demo mode · Showing jobs submitted in this browser session.")

    job_list = st.session_state.get("demo_jobs", [])
    if not job_list:
        st.info("No jobs yet.")
        return

    st.dataframe(list(reversed(job_list)), hide_index=True)


def results():
    st.title("Results & Benchmarking")
    results_tab, benchmark_tab = st.tabs(["Results", "Benchmarking"])

    with results_tab:
        st.caption("Demo mode · Calculates averages from the selected preview rows.")

        preview = st.session_state.get("dataset_preview")
        dataset_name = st.session_state.get("dataset_name")

        if preview is None:
            st.info("Select a dataset in Dataset Management first.")
        else:
            st.write(f"Dataset: {dataset_name}")

            group_options = [
                column
                for column in preview.columns
                if preview[column].map(pd.api.types.is_scalar).all()
            ]
            numeric_columns = preview.select_dtypes(include="number").columns.tolist()

            if not group_options or not numeric_columns:
                st.info("An average needs a grouping column and a numeric column.")
            else:
                group_column = st.selectbox(
                    "Group by",
                    group_options,
                    key="result_group_column",
                )
                value_column = st.selectbox(
                    "Column to average",
                    numeric_columns,
                    key="result_value_column",
                )

                result_column = f"Average of {value_column}"
                if result_column == group_column:
                    result_column = f"{result_column} (result)"

                summary = (
                    preview.groupby(group_column, dropna=False)[value_column]
                    .mean()
                    .reset_index(name=result_column)
                )

                st.dataframe(summary, hide_index=True)
                st.download_button(
                    "Download preview result",
                    data=summary.to_csv(index=False).encode("utf-8"),
                    file_name="aggregation_preview.csv",
                    mime="text/csv",
                )

    with benchmark_tab:
        st.caption("Awaiting Spark measurements from cloud runs.")
        st.dataframe(
            {
                "Workers": [1, 2, 4, 8],
                "Execution time (s)": ["—"] * 4,
                "Speedup": ["—"] * 4,
                "Efficiency": ["—"] * 4,
            },
            hide_index=True,
        )


page = st.navigation([
    st.Page(dashboard, title="Dashboard", default=True),
    st.Page(datasets, title="Dataset Management"),
    st.Page(preparation, title="Data Preparation"),
    st.Page(analytics, title="Analytics"),
    st.Page(jobs, title="Jobs Monitoring"),
    st.Page(results, title="Results & Benchmarking"),
])
page.run()