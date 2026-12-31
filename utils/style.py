import streamlit as st

def applica_stile_stampa():
    st.markdown(
        """
        <style>
        /* Isola le regole SOLO per il momento della stampa fisica */
        @media print {
            
            /* 1. Forza lo sfondo bianco globale sul contenitore principale */
            html, body, .stApp, [data-testid="stAppViewContainer"] {
                background-color: white !important;
                background: white !important;
                color: #111111 !important;
            }

            /* 2. FILTRO GRAFICO PLOTLY (Mantenuto intatto perché funziona) */
            .stPlotlyChart {
                filter: invert(1) hue-rotate(180deg) !important;
                background: transparent !important;
                visibility: visible !important;
                display: block !important;
            }

            /* 3. RISOLUZIONE TABELLE (st.dataframe) */
            /* Applica lo stesso filtro di inversione hardware del grafico al container del dataframe */
            [data-testid="stDataFrameResizable"], [role="grid"], .stTable {
                filter: invert(1) hue-rotate(180deg) !important;
                background: transparent !important;
            }

            /* Forza la visibilità e la larghezza del contenitore della tabella */
            div[data-testid="stDataFrame"] {
                background-color: transparent !important;
            }

            /* Evita interruzioni di pagina scomode per grafici e tabelle */
            .stPlotlyChart, [data-testid="stDataFrameResizable"], .element-container {
                page-break-inside: avoid !important;
                break-inside: avoid !important;
            }

            /* 4. Colore testi, markdown e metriche finanziarie */
            h1, h2, h3, h4, h5, h6, p, span, label, .stMarkdown, [data-testid="stCaptionContainer"] {
                color: #111111 !important;
            }
            [data-testid="stMetric"], div[style*="background-color"] { 
                background-color: #f8f9fa !important;
                border: 1px solid #dee2e6 !important;
                color: #111111 !important;
            }

            /* 5. Nasconde elementi di controllo e barre laterali */
            [data-testid="stSidebar"], header, footer, .stDeployButton, [data-testid="stDecoration"] {
                display: none !important;
            }
            /* Pulsanti leggibili durante la stampa */
            [data-testid="stBaseButton-primary"],
            [data-testid="stBaseButton-secondary"],
            .stButton button,
            .stDownloadButton button {
                background: #f1f3f5 !important;
                background-color: #f1f3f5 !important;
                color: #111111 !important;
                border: 1px solid #adb5bd !important;
            }

            /* Testi interni dei pulsanti */
            .stButton button *,
            .stDownloadButton button * {
                color: #111111 !important;
                -webkit-text-fill-color: #111111 !important;
            }
            /* Mese selezionato: evidenziato in stampa */
            .stButton button[kind="primary"],
            [data-testid="stBaseButton-primary"] {
                background-color: #b7e4c7 !important;
                background: #b7e4c7 !important;
                color: #14532d !important;
                border: 2px solid #16803c !important;

                -webkit-print-color-adjust: exact;
                print-color-adjust: exact;
            }

            /* Testo del mese selezionato */
            .stButton button[kind="primary"] *,
            [data-testid="stBaseButton-primary"] * {
                color: #14532d !important;
                -webkit-text-fill-color: #14532d !important;
            }
            /* -----------------------------------
            Expander: intestazioni chiare in stampa
            ----------------------------------- */

            [data-testid="stExpander"] details summary {
                background-color: #e9ecef !important;
                background: #e9ecef !important;
                color: #111111 !important;
                border: 1px solid #adb5bd !important;

                -webkit-print-color-adjust: exact;
                print-color-adjust: exact;
            }

            /* Testo e icone dell'intestazione */
            [data-testid="stExpander"] details summary *,
            [data-testid="stExpander"] details summary svg {
                color: #111111 !important;
                fill: #111111 !important;
                -webkit-text-fill-color: #111111 !important;
            }
        }
        </style>
        """,
        unsafe_allow_html=True
    )
