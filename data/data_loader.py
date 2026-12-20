import streamlit as st
from deltalake import DeltaTable

@st.cache_data(ttl=3600)
def load_gold_table(table_name):
    """Load a Gold Delta table from S3 into a Pandas DataFrame."""

    table_path = f"s3://mb-global-partners/gold/{table_name}/"

    storage_options = {
        "AWS_ACCESS_KEY_ID": st.secrets["aws"]["aws_access_key_id"],
        "AWS_SECRET_ACCESS_KEY": st.secrets["aws"]["aws_secret_access_key"],
        "AWS_REGION": st.secrets["aws"]["region_name"]
    }

    delta_table = DeltaTable(
        table_path,
        storage_options=storage_options
    )

    return delta_table.to_pandas()