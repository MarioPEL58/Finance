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
        }
        </style>
        """,
        unsafe_allow_html=True
    )
