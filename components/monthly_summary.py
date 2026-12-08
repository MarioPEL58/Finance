import streamlit as st


def render_monthly_summary(
    summary
):

    st.markdown("### Alti e bassi")

    cols = st.columns(13)

    with cols[0]:
        st.markdown(
            "**Alti e bassi**"
        )

    months = [
        "Gen", "Feb", "Mar", "Apr",
        "Mag", "Giu", "Lug", "Ago",
        "Set", "Ott", "Nov", "Dic",
    ]

    for i, month in enumerate(months):

        pos, neg = summary[month]

        with cols[i + 1]:

            st.markdown(
                f"""
                <div style="text-align:center">
                    <span style="color:#00C853">
                        ▲{int(pos)}
                    </span>
                    &nbsp;
                    <span style="color:#FF5252">
                        ▼{int(neg)}
                    </span>
                </div>
                """,
                unsafe_allow_html=True,
            )
