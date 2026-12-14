import pandas as pd
import streamlit as st

st.set_page_config(page_title="Cloud Diabetes Analytics", layout="wide")


def dashboard():
    st.title("Dashboard")
    st.info("Demo mode · Choose a page from the sidebar.")


def datasets():
    st.title("Dataset Management")
    st.caption("Demo mode · Select a file to view its details.")

    uploaded_file = st.file_uploader(
        "Choose a dataset",
        type=["csv", "json", "parquet"],
    )

    if uploaded_file is None:
        return

    st.success(f"Selected {uploaded_file.name}")
    st.write(f"File size: {uploaded_file.size:,} bytes")

    if uploaded_file.name.lower().endswith(".csv"):
        try:
            uploaded_file.seek(0)
            preview = pd.read_csv(uploaded_file, nrows=5, encoding="utf-8-sig")
        except ValueError:
            st.error("Could not read this CSV. Check that it is a valid UTF-8 CSV file.")
            return

        st.subheader("CSV preview")
        if preview.empty:
            st.info("This CSV contains column headers but no data rows.")
        else:
            st.dataframe(preview, hide_index=True)

    else:
        st.info("Preview is currently available for CSV files.")


def preparation():
    st.title("Data Preparation")
    st.info("Dataset profiling and cleaning options will appear here.")


def analytics():
    st.title("Analytics")
    st.info("Choose a dataset and configure an analysis here.")


def jobs():
    st.title("Jobs Monitoring")
    st.info("No jobs yet.")


def results():
    st.title("Results & Benchmarking")
    results_tab, benchmark_tab = st.tabs(["Results", "Benchmarking"])

    with results_tab:
        st.info("Completed jobs will appear here.")

    with benchmark_tab:
        st.info("Spark performance measurements will appear here.")


page = st.navigation([
    st.Page(dashboard, title="Dashboard", default=True),
    st.Page(datasets, title="Dataset Management"),
    st.Page(preparation, title="Data Preparation"),
    st.Page(analytics, title="Analytics"),
    st.Page(jobs, title="Jobs Monitoring"),
    st.Page(results, title="Results & Benchmarking"),
])
page.run()