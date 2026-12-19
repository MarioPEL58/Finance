import numpy as np
import pandas as pd
import plotly.express as px
import streamlit as st


def render_bootstrap_chart(
    final_returns: pd.Series,
    n_days: int,
):

    # -----------------------------------
    # Preparazione dati
    # -----------------------------------

    returns = pd.to_numeric(
        final_returns,
        errors="coerce",
    )

    returns = returns.replace(
        [np.inf, -np.inf],
        np.nan,
    ).dropna()

    if returns.empty:
        st.warning(
            "Nessun risultato valido della simulazione"
        )
        return
    # -----------------------------------
    # Rendimento annualizzato
    # -----------------------------------

    annualized_returns = None

    if n_days > 252:

        annualized_returns = (
            (1 + returns / 100) ** (252 / n_days) - 1
        ) * 100
    # -----------------------------------
    # Statistiche
    # -----------------------------------

    avg = returns.mean()
    median = returns.median()

    p5 = returns.quantile(0.05)
    p95 = returns.quantile(0.95)

    negative_pct = (
        (returns < 0).mean() * 100
    )

    # -----------------------------------
    # KPI
    # -----------------------------------

    st.markdown(
        "#### Distribuzione dei rendimenti simulati"
    )

    c1, c2, c3, c4, c5 = st.columns(5)

    c1.metric(
        "Media",
        f"{avg:.2f}%"
    )

    c2.metric(
        "Mediana",
        f"{median:.2f}%"
    )

    c3.metric(
        "Percentile 5%",
        f"{p5:.2f}%"
    )

    c4.metric(
        "Percentile 95%",
        f"{p95:.2f}%"
    )

    c5.metric(
        "Simulazioni negative",
        f"{negative_pct:.1f}%"
    )
    
    if annualized_returns is not None:

        st.markdown(
            "#### Rendimenti annualizzati"
        )

        a1, a2, a3, a4 = st.columns(4)

        a1.metric(
            "Media annualizzata",
            f"{annualized_returns.mean():.2f}%"
        )

        a2.metric(
            "Mediana annualizzata",
            f"{annualized_returns.median():.2f}%"
        )

        a3.metric(
            "Percentile 5% annualizzato",
            f"{annualized_returns.quantile(0.05):.2f}%"
        )

        a4.metric(
            "Percentile 95% annualizzato",
            f"{annualized_returns.quantile(0.95):.2f}%"
        )
    # -----------------------------------
    # Istogramma
    # -----------------------------------

    plot_df = pd.DataFrame(
        {
            "Performance": returns.to_numpy()
        }
    )

    fig = px.histogram(
        plot_df,
        x="Performance",
        nbins=60,
        title="Distribuzione rendimenti Block Bootstrap",
    )

    fig.update_traces(
        marker_color="#4472C4",
        opacity=0.85,
    )

    # -----------------------------------
    # Linee statistiche
    # -----------------------------------

    fig.add_vline(
        x=0,
        line_color="gray",
        line_width=1,
    )

    fig.add_vline(
        x=avg,
        line_color="#00BFFF",
        line_width=2,
        line_dash="dash",
    )

    fig.add_vline(
        x=median,
        line_color="#FFD700",
        line_width=2,
        line_dash="dash",
    )

    fig.add_vline(
        x=p5,
        line_color="#FF5252",
        line_width=2,
        line_dash="dot",
    )

    fig.add_vline(
        x=p95,
        line_color="#00C853",
        line_width=2,
        line_dash="dot",
    )

    # -----------------------------------
    # Layout
    # -----------------------------------

    fig.update_layout(
        height=500,
        showlegend=False,
        xaxis_title="Rendimento simulato (%)",
        yaxis_title="Numero simulazioni",
        bargap=0.05,
    )

    st.plotly_chart(
        fig,
        width="stretch",
    )

    # -----------------------------------
    # Legenda
    # -----------------------------------

    st.caption(
        "🔵 Media | "
        "🟡 Mediana | "
        "🔴 Percentile 5% | "
        "🟢 Percentile 95%"
    )