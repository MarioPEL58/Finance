import streamlit as st
from utils.i18n import t

# -----------------------------------
# Help parametri Monte Carlo
# -----------------------------------

def render_help_montecarlo():

    with st.expander(
        t("mc_help_title"),
        expanded=False,
    ):

        st.markdown(
            t("mc_help_text")
        )