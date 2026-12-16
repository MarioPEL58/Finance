import numpy as np
import pandas as pd


def simulate_block_bootstrap(
    close: pd.Series,
    n_simulations: int = 5000,
    block_size: int = 20,
    n_days: int = 252,
    seed: int = 42,
):

    # -----------------------------------
    # Preparazione rendimenti storici
    # -----------------------------------

    close = (
        close
        .dropna()
        .sort_index()
        .astype(float)
    )

    if len(close) < 2:
        raise ValueError(
            "Storico insufficiente per la simulazione"
        )

    if not np.isfinite(close.to_numpy()).all() or (close <= 0).any():
        raise ValueError(
            "I prezzi devono essere positivi e validi"
        )

    returns = (
        close.pct_change()
        .dropna()
        .to_numpy()
    )

    n_returns = len(returns)

    # -----------------------------------
    # Validazione parametri
    # -----------------------------------

    if not 1 <= block_size <= n_returns:
        raise ValueError(
            "Block size non compatibile con lo storico"
        )

    if n_simulations < 1 or n_days < 1:
        raise ValueError(
            "Parametri di simulazione non validi"
        )

    rng = np.random.default_rng(seed)

    # -----------------------------------
    # Numero blocchi necessari
    # -----------------------------------

    n_blocks = int(
        np.ceil(n_days / block_size)
    )

    max_start = n_returns - block_size + 1

    # -----------------------------------
    # Estrazione casuale blocchi
    # -----------------------------------

    starts = rng.integers(
        0,
        max_start,
        size=(n_simulations, n_blocks),
    )

    offsets = np.arange(block_size)

    indices = (
        starts[:, :, None]
        + offsets[None, None, :]
    )

    simulated_returns = (
        returns[indices]
        .reshape(n_simulations, -1)
        [:, :n_days]
    )

    # -----------------------------------
    # Ricostruzione traiettorie
    # -----------------------------------

    simulated_prices = np.cumprod(
        1 + simulated_returns,
        axis=1,
    )

    # Prezzo iniziale normalizzato a 1
    simulated_prices = np.concatenate(
        [
            np.ones((n_simulations, 1)),
            simulated_prices,
        ],
        axis=1,
    )

    # -----------------------------------
    # DataFrame simulazioni
    # -----------------------------------

    paths_df = pd.DataFrame(
        simulated_prices.T,
        index=pd.Index(
            range(n_days + 1),
            name="Seduta",
        ),
        columns=[
            f"Sim_{i + 1}"
            for i in range(n_simulations)
        ],
    )

    # -----------------------------------
    # Rendimenti finali percentuali
    # -----------------------------------

    final_returns = (
        paths_df.iloc[-1] - 1
    ) * 100

    final_returns.name = "Performance"

    return paths_df, final_returns