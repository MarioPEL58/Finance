import streamlit as st

from utils.i18n import t


# --------------------------------------------------
# Selettore modalità visualizzazione
# --------------------------------------------------

def render_view_mode():

    # Stato persistente, indipendente dal widget
    if "analysis_view_mode_saved" not in st.session_state:
        st.session_state["analysis_view_mode_saved"] = "vertical"

    # Ripristina il widget se Streamlit ha eliminato la sua chiave
    if "analysis_view_mode_widget" not in st.session_state:
        st.session_state["analysis_view_mode_widget"] = (
            st.session_state["analysis_view_mode_saved"]
        )

    def save_view_mode():
        st.session_state["analysis_view_mode_saved"] = (
            st.session_state["analysis_view_mode_widget"]
        )

    view_mode = st.segmented_control(
        t("analysis_view_mode"),
        options=["vertical", "horizontal"],
        selection_mode="single",
        required=True,
        format_func=lambda x: (
            t("view_vertical")
            if x == "vertical"
            else t("view_horizontal")
        ),
        key="analysis_view_mode_widget",
        on_change=save_view_mode,
    )

    return view_mode