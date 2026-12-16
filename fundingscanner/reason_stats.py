"""Bounded aggregate reason counts and one timing witness, never a tick archive."""
class ReasonStats:
    MAX_KEYS=1024
    def __init__(self):self.items={};self.overflow=0
    def record(self,contract,kind,reasons,sampled_at,state,clock,opposite=None,opposite_clock=None):
        for reason in set(reasons):
            key=(contract,kind,reason)
            if key not in self.items:
                if len(self.items)>=self.MAX_KEYS:self.overflow+=1;continue
                self.items[key]={'contract_id':contract,'kind':kind,'reason':reason,'count':0,'first_at':sampled_at.isoformat()}
            row=self.items[key];row['count']+=1;row['last_at']=sampled_at.isoformat()
            source=state.get('state_validated_source_ms');other=(opposite or {}).get('state_validated_source_ms')
            row['last_timing_witness']={'sampled_ms':int(sampled_at.timestamp()*1000),
                'last_received_ms':state.get('last_received_ms'),'source_ms':source,
                'offset_ms':clock.get('offset_ms'),'uncertainty_ms':clock.get('uncertainty_ms'),
                'other_source_ms':other,'other_offset_ms':(opposite_clock or {}).get('offset_ms')}
    def export(self):return {'version':1,'items':[self.items[k] for k in sorted(self.items)],'overflow_count':self.overflow}
