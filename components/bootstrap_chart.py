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

    if n_days <= 0:
        st.error(
            "Orizzonte simulato non valido"
        )
        return

    # -----------------------------------
    # Scelta tipo rendimento
    # -----------------------------------

    if n_days > 252:

        annualized_returns = (
            (1 + returns / 100) ** (252 / n_days) - 1
        ) * 100

        return_view = st.radio(
            "Tipo rendimento",
            ["Annualizzato", "Cumulato"],
            horizontal=True,
            key="bootstrap_return_view",
        )

        if return_view == "Annualizzato":
            plot_returns = annualized_returns
        else:
            plot_returns = returns

    else:

        return_view = "Cumulato"
        plot_returns = returns

    # -----------------------------------
    # Statistiche
    # -----------------------------------

    avg = plot_returns.mean()
    median = plot_returns.median()

    p5 = plot_returns.quantile(0.05)
    p95 = plot_returns.quantile(0.95)

    negative_pct = (
        (plot_returns < 0).mean() * 100
    )

    # -----------------------------------
    # Titolo e informazioni
    # -----------------------------------

    st.markdown(
        "#### Distribuzione dei rendimenti simulati"
    )

    years_simulated = n_days / 252

    st.caption(
        f"Orizzonte: {n_days} sedute "
        f"(circa {years_simulated:.2f} anni) | "
        f"Rendimento {return_view.lower()}"
    )

    # -----------------------------------
    # KPI
    # -----------------------------------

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

    # -----------------------------------
    # Istogramma
    # -----------------------------------

    plot_df = pd.DataFrame(
        {
            "Performance": plot_returns.to_numpy()
        }
    )

    fig = px.histogram(
        plot_df,
        x="Performance",
        nbins=60,
        title=(
            f"Distribuzione rendimenti "
            f"{return_view.lower()}"
        ),
    )

    fig.update_traces(
        marker_color="#4472C4",
        opacity=0.85,
    )

    # -----------------------------------
    # Linee statistiche
    # -----------------------------------

    # Zero
    fig.add_vline(
        x=0,
        line_color="gray",
        line_width=1,
    )

    # Media
    fig.add_vline(
        x=avg,
        line_color="#00BFFF",
        line_width=2,
        line_dash="dash",
    )

    # Mediana
    fig.add_vline(
        x=median,
        line_color="#FFD700",
        line_width=2,
        line_dash="dash",
    )

    # Percentile 5%
    fig.add_vline(
        x=p5,
        line_color="#FF5252",
        line_width=2,
        line_dash="dot",
    )

    # Percentile 95%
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
        xaxis_title=(
            f"Rendimento {return_view.lower()} (%)"
        ),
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