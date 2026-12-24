import streamlit as st
from utils.i18n import t

def render_kpi(results_df, close):

    # -----------------------------------
    # Calcolo KPI
    # -----------------------------------

    avg_perf = results_df["Performance"].mean()

    median_perf = results_df["Performance"].median()

    positive_pct = (
        (results_df["Performance"] > 0).mean()
        * 100
    )

    best_perf = results_df["Performance"].max()

    worst_perf = results_df["Performance"].min()

    start = close.iloc[0]
    end = close.iloc[-1]

    years_total = (
        close.index[-1] - close.index[0]
    ).days / 365.25

    cagr = (
        (end / start) ** (1 / years_total) - 1
    ) * 100 if years_total > 0 and start > 0 else 0.0

    # -----------------------------------
    # Visualizzazione KPI
    # -----------------------------------

    c1, c2, c3, c4, c5, c6 = st.columns(6)

    with c1:
        st.metric(
            t("kpi_average"),
            f"{avg_perf:.2f}%"
        )

    with c2:
        st.metric(
            t("kpi_median"),
            f"{median_perf:.2f}%"
        )

    with c3:
        st.metric(
            t("kpi_cagr"),
            f"{cagr:.2f}%"
        )

    with c4:
        st.metric(
            t("kpi_positive_years"),
            f"{positive_pct:.1f}%"
        )

    with c5:
        st.metric(
            t("kpi_best_year"),
            f"{best_perf:.2f}%"
        )

    with c6:
        st.metric(
            t("kpi_worst_year"),
            f"{worst_perf:.2f}%"
        )

    return avg_perf