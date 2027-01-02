import streamlit as st

from utils.i18n import t


# --------------------------------------------------
# Expander principali delle analisi
# --------------------------------------------------

EXPANDER_KEYS = [
    "exp_ytd",
    "exp_highs",
    "exp_monthly",
    "exp_drawdown",
    "exp_rolling",
    "exp_benchmark",
    "exp_montecarlo",
]


# --------------------------------------------------
# Gestione apertura / chiusura
# --------------------------------------------------

def set_all_expanders(expanded: bool):

    for key in EXPANDER_KEYS:
        st.session_state[key] = expanded


# --------------------------------------------------
# Controlli globali
# --------------------------------------------------

def render_analysis_controls():

    c1, c2 = st.columns(2)

    with c1:

        st.button(
            t("expand_all"),
            key="expand_all_button",
            on_click=set_all_expanders,
            args=(True,),
            use_container_width=True,
        )

    with c2:

        st.button(
            t("collapse_all"),
            key="collapse_all_button",
            on_click=set_all_expanders,
            args=(False,),
            use_container_width=True,
        )