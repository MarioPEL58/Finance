import pandas as pd
import streamlit as st
from utils.i18n import t

from services.portfolio_presets import (
    get_portfolio_presets,
    get_portfolio_preset,
    format_portfolio_preset,
)
from services.isin import (
    is_isin,
    search_isin,
)

# --------------------------------------------------
# Conversione portafoglio in formula
# --------------------------------------------------

def build_portfolio_formula(df):
    
    # Un solo strumento
    if len(df) == 1:

        ticker = str(
            df.iloc[0]["ticker"]
        ).strip().upper()

        return ticker

    # Più strumenti
    parts = []

    for _, row in df.iterrows():

        ticker = str(row["ticker"]).strip().upper()
        weight = float(row["weight"])

        if not ticker or weight <= 0:
            continue

        parts.append(
            f"{weight:g}% {ticker}"
        )

    return " + ".join(parts)


# --------------------------------------------------
# Portfolio Builder
# --------------------------------------------------

def render_portfolio_builder():

    st.markdown(f"### 🧩 {t('builder_title')}")

    # Versione editor
    if "portfolio_editor_version" not in st.session_state:
        st.session_state["portfolio_editor_version"] = 0
    # -----------------------------------
    # Selezione portafoglio
    # -----------------------------------

    presets = get_portfolio_presets()

    selected_preset = st.selectbox(
        t("builder_preset"),
        presets,
        format_func=format_portfolio_preset,
        key="portfolio_builder_preset",
    )

    # -----------------------------------
    # Inizializzazione
    # -----------------------------------

    if (
        "portfolio_builder_df" not in st.session_state
        or st.session_state.get("portfolio_builder_loaded")
        != selected_preset
    ):

        st.session_state["portfolio_builder_df"] = pd.DataFrame(
            get_portfolio_preset(selected_preset)
        )

        st.session_state["portfolio_builder_loaded"] = (
            selected_preset
        )

        # Resetta lo stato del data editor
        # st.session_state.pop(
        #     "portfolio_builder_editor",
        #     None,
        # )
        st.session_state[
            "portfolio_editor_version"
        ] += 1
    # -----------------------------------
    # Tabella modificabile
    # -----------------------------------

    edited_df = st.data_editor(
        st.session_state["portfolio_builder_df"],
        num_rows="dynamic",
        hide_index=True,
        width="stretch",
        key=(
            f"portfolio_builder_editor_"
            f"{st.session_state['portfolio_editor_version']}"
        ),
        column_config={
            "ticker": st.column_config.TextColumn(
                 t("builder_ticker"),
                required=True,
            ),
            "weight": st.column_config.NumberColumn(
                t("builder_weight"),
                min_value=0.0,
                max_value=100.0,
                step=1.0,
                format="%.2f",
                required=True,
            ),
            "asset": st.column_config.TextColumn(
                 t("builder_asset"),
            ),
        },
    )
    # -----------------------------------
    # Ricerca ISIN
    # -----------------------------------

    isin_rows = []

    for idx, row in edited_df.iterrows():

        value = str(row["ticker"]).strip().upper()

        if is_isin(value):
            isin_rows.append((idx, value))


    if isin_rows:

        st.markdown(f"#### {t('builder_search_title')}")

        selected_row = st.selectbox(
            t("builder_search_select"),
            isin_rows,
            format_func=lambda x: x[1],
            key="builder_selected_isin",
        )

        if st.button(
            t("builder_search_button"),
            key="builder_search_isin",
        ):

            try:

                candidates = search_isin(
                    selected_row[1]
                )

                st.session_state["isin_candidates"] = (
                    candidates
                )

                st.session_state["isin_selected_row"] = (
                    selected_row[0]
                )

            except ValueError as e:

                st.error(str(e))

        candidates = st.session_state.get(
            "isin_candidates",
            []
        )

        if candidates:

            options = [
                item["ticker"]
                for item in candidates
            ]

            selected_ticker = st.selectbox(
                t("builder_resolved_ticker"),
                options,
                format_func=lambda ticker: next(
                    (
                        f'{item["ticker"]} | '
                        f'{item["name"]} | '
                        f'{item["exchange"]}'
                    )
                    for item in candidates
                    if item["ticker"] == ticker
                ),
                key="builder_resolved_ticker",
            )

            if st.button(
                 t("builder_apply_ticker"),
                key="builder_apply_isin",
            ):

                row_idx = st.session_state[
                    "isin_selected_row"
                ]

                updated_df = edited_df.copy()

                updated_df.loc[
                    row_idx,
                    "ticker",
                ] = selected_ticker

                # Salva il DataFrame aggiornato
                st.session_state[
                    "portfolio_builder_df"
                ] = updated_df

                # Forza la ricostruzione dell'editor
                st.session_state[
                    "portfolio_editor_version"
                ] += 1

                # Pulisce la ricerca precedente
                st.session_state.pop(
                    "isin_candidates",
                    None,
                )

                st.session_state.pop(
                    "isin_selected_row",
                    None,
                )

                st.rerun()

    if any(
        is_isin(ticker)
        for ticker in edited_df["ticker"]
    ):
        st.warning(
            t("builder_resolve_isin")
        )
        return None
    # -----------------------------------
    # Validazione
    # -----------------------------------

    if edited_df.empty:
        st.warning(t("builder_resolve_isin"))
        return None

    edited_df = edited_df.copy()

    edited_df["ticker"] = (
        edited_df["ticker"]
        .fillna("")
        .astype(str)
        .str.strip()
        .str.upper()
    )

    edited_df["weight"] = pd.to_numeric(
        edited_df["weight"],
        errors="coerce",
    )

    if (
        edited_df["ticker"].eq("").any()
        or edited_df["weight"].isna().any()
    ):
        st.warning(
            t("builder_invalid")
        )
        return None

    if (edited_df["weight"] <= 0).any():
        st.warning(
            t("builder_invalid")
        )
        return None

    if edited_df["ticker"].duplicated().any():
        st.warning(t("builder_duplicate"))
        return None

    total_weight = edited_df["weight"].sum()

    st.metric(
        t("builder_total_weight"),
        f"{total_weight:.2f}%",
    )

    if abs(total_weight - 100.0) > 0.01:
        st.warning(t("builder_weight_error"))
        return None

    # -----------------------------------
    # Formula
    # -----------------------------------

    formula = build_portfolio_formula(
        edited_df
    )

    st.code(
        formula,
        language=None,
    )

    # -----------------------------------
    # Applica portafoglio
    # -----------------------------------

    if st.button(
        t("builder_apply"),
        type="primary",
        key="apply_portfolio_builder",
    ):

        return formula

    return None