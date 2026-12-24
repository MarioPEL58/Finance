import streamlit as st
import plotly.express as px
from utils.i18n import t

def render_ytd_chart(
    results_df,
    title_name,
    selected_month_label,
    avg_perf,
):

    chart_df = results_df.copy()

    chart_df["Colore"] = (
        chart_df["Performance"].apply(
            lambda x: "green" if x >= 0 else "red"
        )
    )

    fig = px.bar(
        chart_df,
        x="Anno",
        y="Performance",
        labels={
            "Anno": t("ytd_axis_year"),
            "Performance": t("ytd_axis_performance"),
        },
        color="Colore",
        color_discrete_map={
            "green": "#2ca02c",
            "red": "#d62728",
        },
        title=t(
            "ytd_chart_title",
            name=title_name,
            month=selected_month_label,
        ),
    )

    fig.add_hline(
        y=0,
        line_color="black",
        line_width=1,
    )

    fig.add_hline(
        y=avg_perf,
        line_dash="dash",
        line_color="#00BFFF",
        line_width=2,
        annotation_text=t("ytd_chart_average",value=avg_perf,),
        annotation_position="top right",
    )

    fig.update_layout(
        showlegend=False,
        height=600,
    )

    st.plotly_chart(
        fig,
        width="stretch",
    )