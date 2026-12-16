"""Reviewed fixed pilot scope. No network calls or automatic daily rotation."""
BASELINE_SYMBOLS = ('BTCUSDT','ETHUSDT','ZECUSDT','XRPUSDT','SOLUSDT','AKEUSDT','HYPEUSDT','NEARUSDT','1000PEPEUSDT','UAIUSDT')
NEW_ASSETS = ('EDEN', 'BNB', 'ARB', 'ENA', 'AAVE', 'SUI', 'DOGE', 'TAO', 'ADA', 'PIEVERSE')
LATEST_ADDITION = (
    'RIVER', 'AVAX', 'BTW', 'TRUMP', 'XLM', 'AT', 'INJ', 'BCH', 'TRX', 'LTC',
    'OP', 'CAP', 'LINK', 'HBAR', 'TIA', 'WLD', 'APT', 'UNI', 'FARTCOIN', 'BARD',
)
SYMBOLS = (*BASELINE_SYMBOLS, *(asset + 'USDT' for asset in (*NEW_ASSETS, *LATEST_ADDITION)))
ASSETS = tuple(symbol[:-4] for symbol in SYMBOLS)
