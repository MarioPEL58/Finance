import re


def parse_portfolio(symbol):

    symbol = symbol.strip().upper()

    portfolio = []

    # Ticker singolo
    if "+" not in symbol and "*" not in symbol:

        portfolio.append(
            (symbol, 1.0)
        )

        return portfolio

    parts = symbol.split("+")

    for part in parts:

        part = part.strip()

        # Formato: 60% MSFT
        match = re.fullmatch(
            r"(\d+(?:\.\d+)?)%\s*([A-Z0-9\.\-\^=]+)",
            part
        )

        if match:

            weight = (
                float(match.group(1))
                / 100
            )

            ticker = match.group(2)

            portfolio.append(
                (ticker, weight)
            )

            continue

        # Formato: MSFT*60
        if "*" in part:

            try:

                ticker, value = (
                    part.rsplit("*", 1)
                )

                weight = (
                    float(value)
                    / 100
                )

                portfolio.append(
                    (
                        ticker.strip(),
                        weight,
                    )
                )

                continue

            except ValueError:

                pass

        raise ValueError(
            f"Formula non valida: {part}"
        )

    total_weight = sum(
        weight
        for _, weight in portfolio
    )

    if abs(total_weight - 1) > 0.001:

        raise ValueError(
            f"I pesi devono sommare 100%. Attuale: {total_weight*100:.1f}%"
        )

    return portfolio
