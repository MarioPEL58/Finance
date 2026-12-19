import streamlit as st

# -----------------------------------
# Help parametri Monte Carlo
# -----------------------------------

HELP_SIMULATIONS = (
    "Numero di scenari Monte Carlo generati. "
    "Ogni simulazione costruisce una traiettoria "
    "alternativa utilizzando rendimenti storici. "
    "Un numero maggiore rende più stabile la "
    "distribuzione stimata, ma aumenta il tempo "
    "di calcolo."
)

HELP_BLOCK_SIZE = (
    "Numero di sedute storiche consecutive "
    "mantenute insieme durante il campionamento. "
    "Blocchi più piccoli mescolano maggiormente "
    "i rendimenti; blocchi più grandi conservano "
    "sequenze storiche più lunghe."
)

HELP_HORIZON = (
    "Durata di ogni traiettoria simulata, "
    "espressa in sedute di mercato. "
    "Indicativamente 252 sedute corrispondono "
    "a un anno, 504 a due anni e 1260 a cinque anni. "
    "I rendimenti mostrati sono cumulati "
    "sull'intero orizzonte selezionato."
)

def render_help_montecarlo():

    with st.expander(
        "ℹ️ Come funziona la simulazione?",
        expanded=False,
    ):

        st.markdown(
            """
            Il **Block Bootstrap Monte Carlo** genera
            scenari alternativi combinando blocchi di
            rendimenti giornalieri realmente osservati.

            ### Come funziona

            1. Calcola i rendimenti giornalieri storici.
            2. Estrae casualmente blocchi di sedute consecutive.
            3. Combina i blocchi per costruire nuove traiettorie.
            4. Ripete il procedimento per il numero di
               simulazioni richiesto.
            5. Calcola la distribuzione dei rendimenti finali.

            ### Parametri

            **Numero simulazioni**

            Indica quante traiettorie alternative vengono generate.

            **Dimensione blocchi**

            Indica quante sedute storiche consecutive vengono
            mantenute insieme durante il campionamento.

            **Orizzonte simulato**

            Indica la durata di ogni simulazione.
            Indicativamente 252 sedute corrispondono a un anno.

            ### Interpretazione dei risultati

            - **Media:** rendimento medio delle simulazioni.
            - **Mediana:** rendimento centrale.
            - **Percentile 5%:** soglia inferiore del 5% degli scenari.
            - **Percentile 95%:** soglia inferiore del 95% degli scenari.
            - **Simulazioni negative:** percentuale delle
              traiettorie con rendimento finale negativo.
              
            ### Rendimento cumulato e annualizzato

            Il rendimento cumulato rappresenta la variazione
            complessiva del capitale durante l'intero orizzonte simulato.

            Per simulazioni superiori a 252 sedute viene mostrato
            anche il rendimento annualizzato.

            Il rendimento annualizzato rappresenta il tasso annuo
            composto equivalente al rendimento cumulato ottenuto.

            I valori annualizzati vengono calcolati separatamente
            per ciascuna simulazione.

            ### Limiti

            Le simulazioni utilizzano esclusivamente lo storico
            disponibile e non rappresentano previsioni certe
            dei rendimenti futuri.
            """
        )