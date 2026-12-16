import unittest
from fundingscanner.universe import rank_candidates

class UniverseTests(unittest.TestCase):
    def fixture(self):
        b=[dict(symbol=x+'USDT',baseAsset=x,quoteAsset='USDT',marginAsset='USDT',contractType='PERPETUAL',status='TRADING') for x in ('AAA','BBB')]
        y=[dict(symbol=x+'USDT',baseCoin=x,quoteCoin='USDT',settleCoin='USDT',contractType='LinearPerpetual',status='Trading') for x in ('AAA','BBB')]
        bt=[dict(symbol='AAAUSDT',quoteVolume='90000000'),dict(symbol='BBBUSDT',quoteVolume='4000000')]
        yt=[dict(symbol='AAAUSDT',turnover24h='2000000'),dict(symbol='BBBUSDT',turnover24h='3000000')]
        return b,y,bt,yt
    def test_weaker_side_not_sum(self):
        self.assertEqual([r['symbol'] for r in rank_candidates(*self.fixture())],['BBBUSDT','AAAUSDT'])
    def test_strict_threshold_unknown_and_nonfinite(self):
        for v in ('1000000','NaN','Infinity',None,'','-5'):
            b,y,bt,yt=self.fixture();bt[0]['quoteVolume']=v
            self.assertEqual(len(rank_candidates(b,y,bt,yt)),1)
    def test_identity_and_type(self):
        for field,value in [('baseCoin','OTHER'),('settleCoin','USDC'),('contractType','LinearFutures'),('status','PreLaunch')]:
            b,y,bt,yt=self.fixture();y[0][field]=value
            self.assertEqual(len(rank_candidates(b,y,bt,yt)),1)
    def test_duplicate_refused(self):
        b,y,bt,yt=self.fixture()
        with self.assertRaises(ValueError):rank_candidates(b,y,bt+bt,yt)
    def test_deterministic_tie_and_decimal(self):
        b,y,bt,yt=self.fixture();bt[1]['quoteVolume']='2000000.00000000000001';yt[1]['turnover24h']=bt[1]['quoteVolume']
        self.assertEqual(rank_candidates(b,y,bt,yt)[0]['symbol'],'BBBUSDT')
        bt[1]['quoteVolume']=yt[1]['turnover24h']='2000000'
        self.assertEqual(rank_candidates(b,y,bt,yt)[0]['symbol'],'AAAUSDT')
if __name__=='__main__':unittest.main()
