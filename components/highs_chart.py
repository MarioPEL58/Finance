import streamlit as st
import plotly.express as px


def render_highs_chart(
    highs_df,
):

    st.markdown("### Nuovi Massimi")

    fig_highs = px.bar(
        highs_df,
        x="Mese",
        y="NuoviMassimi",
        title="Mesi con nuovi massimi annuali",
        text="NuoviMassimi",
    )

    fig_highs.update_traces(
        textposition="outside",
        textfont_size=14,
        cliponaxis=False,
        marker_color="#2ca02c",
    )

    max_value = highs_df["NuoviMassimi"].max()

    fig_highs.update_layout(
        height=350,
        showlegend=False,
        yaxis_range=[
            0,
            max_value + 2,
        ],
    )

    st.plotly_chart(
        fig_highs,
        width="stretch",
    )