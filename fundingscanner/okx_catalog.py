"""Reviewed mapping into the scanner's canonical base units."""
from .scope import ASSETS

INSTRUMENTS = {
    ('PEPE' if asset == '1000PEPE' else asset) + '-USDT-SWAP': asset
    for asset in ASSETS if asset != 'UAI'
}
ASSET_INSTRUMENTS = {asset: instrument for instrument, asset in INSTRUMENTS.items()}
