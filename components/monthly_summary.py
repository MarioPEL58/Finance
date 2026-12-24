import streamlit as st
from utils.i18n import t

def render_monthly_summary_old (
    summary
):

    st.markdown("### Alti e bassi")

    cols = st.columns(13)

    with cols[0]:
        st.markdown(
            "**Altiee Bassi**"
        )

    months = [
        "Gen", "Feb", "Mar", "Apr",
        "Mag", "Giu", "Lug", "Ago",
        "Set", "Ott", "Nov", "Dic",
        "Totale",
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



def render_monthly_summary(summary):

    month_names = [
        "Gen", "Feb", "Mar", "Apr",
        "Mag", "Giu", "Lug", "Ago",
        "Set", "Ott", "Nov", "Dic",
        "Totale",
    ]

    cols = st.columns(
        [1.5] + [1] * 13
    )

    with cols[0]:

        st.markdown(
            f"**{t('summary_highs_lows')}**"
        )

    for i, month in enumerate(month_names):

        positive, negative = summary[month]

        with cols[i + 1]:
            
            st.markdown(
                f":green[**▲{int(positive)}**]  "
                f":red[**▼{int(negative)}**]"
            )
