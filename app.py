from pathlib import Path
import streamlit as st

st.set_page_config(page_title="E-Commerce Data Pipeline", layout="wide")

st.markdown("<style>img {max-width: 100%; height: auto;}</style>",
            unsafe_allow_html=True)

st.link_button(
    "View code on GitHub",
    "https://github.com/sujitgawade893/ecom-multisource-integration-adf-databricks",
)

readme = Path(__file__).parent / "README.md"
st.markdown(readme.read_text(encoding="utf-8"), unsafe_allow_html=True)
