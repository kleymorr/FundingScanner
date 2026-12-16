import unittest
from fundingscanner.pins import PinKey

class PinKeyTests(unittest.TestCase):
    def test_directions_and_assets_are_distinct_memberships(self):
        self.assertNotEqual(PinKey('BTC','binance','bybit'),PinKey('BTC','bybit','binance'))
        self.assertNotEqual(PinKey('BTC','binance','bybit'),PinKey('ETH','binance','bybit'))
    def test_invalid_or_ambiguous_codes_fail_before_database_access(self):
        for values in [('btc','binance','bybit'),('BTC/USDT','binance','bybit'),('BTC','binance','binance'),('BTC','Binance','bybit'),('BTC','binance;DELETE','bybit'),(None,'binance','bybit')]:
            with self.subTest(values=values),self.assertRaises(ValueError):PinKey(*values)

if __name__=='__main__':unittest.main()
