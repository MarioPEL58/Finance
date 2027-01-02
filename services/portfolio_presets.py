# -----------------------------------
# Portafogli predefiniti
# -----------------------------------

PORTFOLIO_PRESETS = {

    "Golden Butterfly UCITS": [
        {
            "ticker": "CSSPX.MI",
            "weight": 20.0,
            "asset": "Azionario USA",
        },
        {
            "ticker": "ZPRV.DE",
            "weight": 20.0,
            "asset": "Small Cap Value USA",
        },
        {
            "ticker": "DTLA.L",
            "weight": 20.0,
            "asset": "Treasury USA 20+ anni",
        },
        {
            "ticker": "IBTS.MI",
            "weight": 20.0,
            "asset": "Treasury USA 1-3 anni",
        },
        {
            "ticker": "SGLD.MI",
            "weight": 20.0,
            "asset": "Oro fisico",
        },
    ],
    "60/40 UCITS": [
        {
            "ticker": "CSSPX.MI",
            "weight": 60.0,
            "asset": "Azionario USA",
        },
        {
            "ticker": "AGGH.MI",
            "weight": 40.0,
            "asset": "Obbligazionario globale EUR Hedged",
        },
    ],
        "All Weather UCITS": [
        {
            "ticker": "CSSPX.MI",
            "weight": 30.0,
            "asset": "Azionario USA",
        },
        {
            "ticker": "DTLA.L",
            "weight": 40.0,
            "asset": "Treasury USA 20+ anni",
        },
        {
            "ticker": "IBTM.MI",
            "weight": 15.0,
            "asset": "Treasury USA 7-10 anni",
        },
        {
            "ticker": "SGLD.MI",
            "weight": 7.5,
            "asset": "Oro fisico",
        },
        {
            "ticker": "CMOD.MI",
            "weight": 7.5,
            "asset": "Materie prime",
        },
    ],
        "Momentum World UCITS": [
        {
            "ticker": "IWMO.MI",
            "weight": 100.0,
            "asset": "Azionario World Momentum",
        },
    ],

    "Momentum 60/40 UCITS": [
        {
            "ticker": "IWMO.MI",
            "weight": 60.0,
            "asset": "Azionario World Momentum",
        },
        {
            "ticker": "AGGH.MI",
            "weight": 40.0,
            "asset": "Obbligazionario globale EUR Hedged",
        },
    ],

    "Core-Satellite Momentum UCITS": [
        {
            "ticker": "SWDA.MI",
            "weight": 70.0,
            "asset": "Azionario globale sviluppato",
        },
        {
            "ticker": "IWMO.MI",
            "weight": 30.0,
            "asset": "Azionario World Momentum",
        },
    ],
}
# -----------------------------------
# Icone portafogli predefiniti
# -----------------------------------

PRESET_ICONS = {
    "Golden Butterfly UCITS": "🦋",
    "60/40 UCITS": "⚖️",
    "All Weather UCITS": "🌦️",
    "Momentum World UCITS": "🌍",
    "Momentum 60/40 UCITS": "🚀",
    "Core-Satellite Momentum UCITS": "🛰️",
}


def format_portfolio_preset(name):
    """Restituisce il nome del preset con la relativa icona."""
    icon = PRESET_ICONS.get(name, "📁")
    return f"{icon} {name}"

def get_portfolio_presets():
    return list(PORTFOLIO_PRESETS.keys())


def get_portfolio_preset(name):
    return [
        item.copy()
        for item in PORTFOLIO_PRESETS[name]
    ]