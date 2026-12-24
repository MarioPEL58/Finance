import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from utils.i18n import t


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
        st.warning(t("boot_no_results"))
        return

    if n_days <= 0:
        st.error(t("boot_invalid_horizon"))
        return

    # -----------------------------------
    # Scelta tipo rendimento
    # -----------------------------------

    if n_days > 252:

        annualized_returns = (
            (1 + returns / 100) ** (252 / n_days) - 1
        ) * 100

        return_view = st.radio(
            t("boot_return_type"),
            ["Annualizzato", "Cumulato"],
            horizontal=True,
            format_func=lambda x: (
                t("boot_annualized")
                if x == "Annualizzato"
                else t("boot_cumulative")
            ),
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
        f"#### {t('boot_distribution')}"
    )

    years_simulated = n_days / 252

    return_type_label = (
        t("boot_annualized").lower()
        if return_view == "Annualizzato"
        else t("boot_cumulative").lower()
    )
    st.caption(
        t(
            "boot_horizon_info",
            days=n_days,
            years=years_simulated,
            return_type=return_type_label,
        )
    )

    # -----------------------------------
    # KPI
    # -----------------------------------

    c1, c2, c3, c4, c5 = st.columns(5)

    c1.metric(t("boot_average"), f"{avg:.2f}%")
    c2.metric(t("boot_median"), f"{median:.2f}%")
    c3.metric(t("boot_p5"), f"{p5:.2f}%")
    c4.metric(t("boot_p95"), f"{p95:.2f}%")
    c5.metric(t("boot_negative"), f"{negative_pct:.1f}%")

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
        title=t(
            "boot_hist_title",
            return_type=return_type_label,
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
        xaxis_title=t(
            "boot_axis_return",
            return_type=return_type_label,
        ),
        yaxis_title=t("boot_axis_count"),
        bargap=0.05,
    )

    st.plotly_chart(
        fig,
        width="stretch",
    )

    # -----------------------------------
    # Legenda
    # -----------------------------------

    st.caption(t("boot_legend"))

def render_bootstrap_paths(
    paths_df: pd.DataFrame,
):

    if paths_df is None or paths_df.empty:
        st.warning(t("boot_no_paths"))
        return
    # -----------------------------------
    # Opzioni visualizzazione
    # -----------------------------------

    show_paths = st.toggle(
        t("boot_show_paths"),
        value=False,
        key="bootstrap_show_paths",
    )
    # -----------------------------------
    # Calcolo percentili
    # -----------------------------------

    p5 = paths_df.quantile(0.05, axis=1)
    p25 = paths_df.quantile(0.25, axis=1)
    median = paths_df.median(axis=1)
    p75 = paths_df.quantile(0.75, axis=1)
    p95 = paths_df.quantile(0.95, axis=1)

    # Conversione in rendimento cumulato %
    # Le traiettorie partono da 1

    p5 = (p5 - 1) * 100
    p25 = (p25 - 1) * 100
    median = (median - 1) * 100
    p75 = (p75 - 1) * 100
    p95 = (p95 - 1) * 100

    # -----------------------------------
    # Grafico
    # -----------------------------------

    fig = go.Figure()

    # -----------------------------------
    # Traiettorie individuali
    # -----------------------------------

    if show_paths:

        n_paths = min(
            100,
            paths_df.shape[1],
        )

        # Selezione riproducibile
        rng = np.random.default_rng(42)

        selected_indices = rng.choice(
            paths_df.shape[1],
            size=n_paths,
            replace=False,
        )

        selected_paths = paths_df.iloc[
            :, selected_indices
        ]

        for col in selected_paths.columns:

            fig.add_trace(
                go.Scattergl(
                    x=paths_df.index,
                    y=(selected_paths[col] - 1) * 100,
                    mode="lines",
                    line=dict(
                        color="rgba(180,180,180,0.30)",
                        width=1,
                    ),
                    showlegend=False,
                    hoverinfo="skip",
                )
            )

    x = paths_df.index

    # Banda 5%-95%
    fig.add_trace(
        go.Scatter(
            x=x,
            y=p95,
            mode="lines",
            line=dict(width=0),
            showlegend=False,
            hoverinfo="skip",
        )
    )

    fig.add_trace(
        go.Scatter(
            x=x,
            y=p5,
            mode="lines",
            fill="tonexty",
            fillcolor="rgba(68,114,196,0.15)",
            line=dict(width=0),
            name=t("boot_band_5_95"),
            hoverinfo="skip",
        )
    )

    # Banda 25%-75%
    fig.add_trace(
        go.Scatter(
            x=x,
            y=p75,
            mode="lines",
            line=dict(width=0),
            showlegend=False,
            hoverinfo="skip",
        )
    )

    fig.add_trace(
        go.Scatter(
            x=x,
            y=p25,
            mode="lines",
            fill="tonexty",
            fillcolor="rgba(68,114,196,0.35)",
            line=dict(width=0),
            name=t("boot_band_25_75"),
            hoverinfo="skip",
        )
    )

    # Mediana
    fig.add_trace(
        go.Scatter(
            x=x,
            y=median,
            mode="lines",
            name=t("boot_median"),
            line=dict(
                color="#FFD700",
                width=3,
            ),
        )
    )

    # Linea zero
    fig.add_hline(
        y=0,
        line_color="gray",
        line_width=1,
    )

    fig.update_layout(
        title=t("boot_paths_title"),
        xaxis_title=t("boot_paths_x"),
        yaxis_title=t("boot_paths_y"),
        height=550,
        hovermode="x unified",
    )

    st.plotly_chart(
        fig,
        width="stretch",
    )