"""Read the six logs, verify counts and matched inputs. stdlib only."""
from pathlib import Path
import csv,json,statistics as st,re
import sys, subprocess
if not __debug__:
    raise RuntimeError("Run with assertions enabled")
here=Path(sys.argv[1]).resolve()
record='--record' in sys.argv[2:]
versions=['upstream','P3','final']
networks=['plain','limited']
cases=['short4','json1','json8','text8']
from reproduce import digest_source, SOURCE
assert json.loads((here/'sources.json').read_text())['final'] == digest_source(SOURCE)
rows=[]
for name in versions:
    for net in networks:
        log=(here/(name+'-'+net+'.log')).read_text('utf8')
        assert 'MEASURE\tnetwork\tinterfaces=lo\texternalRoutes=0' in log
        assert 'MEASURE\tdone\tok=true' in log
        assert not re.search(r'Exception|AssertionError|\bERROR\b',log)
        if net=='limited':
            assert 'delay 20ms rate 1Mbit' in log and 'dropped 0,' in log
        else:assert 'netem' not in log
        seen=set()
        for line in log.splitlines():
            if not line.startswith('MEASURE\tbatch\t'):continue
            a=dict(f.split('=',1) for f in line.split('\t')[2:])
            row={'version':name,'network':net,**{k:int(v) if k not in ['digest','case'] else v for k,v in a.items()}}
            key=row['case'],row['round']
            assert key not in seen
            seen.add(key)
            assert row['valueB']==dict(short4=4,json1=1066,json8=8223,text8=8223)[row['case']]
            assert row['writes']==8 and row['copies']==24 and row['responses']==16
            assert row['wireB']==row['requestB']+row['responseB'] and row['verifiedUs']>=row['elapsedUs']>0
            if row['round']>0: rows.append(row)
        assert seen=={(c,r) for c in cases for r in range(6)}
assert len(rows)==120
for c in cases:
    for rnd in range(1,6):
        assert len({r['digest'] for r in rows if r['case']==c and r['round']==rnd})==1
summary=[]
for net in networks:
    for c in cases:
        result=dict(network=net,profile=c)
        for v in versions:
            trials=[r for r in rows if (r['version'],r['network'],r['case'])==(v,net,c)]
            bs=[r['wireB'] for r in trials]
            ms=[r['elapsedUs']/1000 for r in trials]
            result[v+'_checkedMs']=st.median(r['verifiedUs']/1000 for r in trials)
            result.update({v+'_meanB':st.mean(bs),v+'_medianMs':st.median(ms),v+'_lowMs':min(ms),v+'_highMs':max(ms)})
        for v in versions[1:]:
            result[v+'_savedB_pct']=round((1-result[v+'_meanB']/result['upstream_meanB'])*100,3)
            result[v+'_time_drop_pct']=round((1-result[v+'_medianMs']/result['upstream_medianMs'])*100,3)
        summary.append(result)
        print(net,c,*(str(result[v+'_meanB'])+'B / '+str(result[v+'_medianMs'])+'ms' for v in versions),'delta final',result['final_savedB_pct'],result['final_time_drop_pct'])
for filename,data in [('batches.csv',rows),('summary.csv',summary)]:
    if record:
        with (here/filename).open('w',encoding='utf8',newline='') as f:
            w=csv.DictWriter(f,fieldnames=list(data[0]))
            w.writeheader()
            w.writerows(data)
    with (here/filename).open(encoding='utf8',newline='') as f:
        assert list(csv.DictReader(f))==[{k:str(x) for k,x in row.items()} for row in data],filename
print('Verified',len(rows),'non-warm batches,',sum(r['copies'] for r in rows),'copies and',sum(r['responses'] for r in rows),'success responses.')



def records(log, tag):
    content = (here/log).read_text()
    assert 'MEASURE\tdone\tok=true' in content
    return [dict(pair.split('=',1) for pair in line.split('\t')[2:])
            for line in content.splitlines() if line.startswith('MEASURE\t'+tag+'\t')]

for name in ('P3','final'):
    pair=records(name+'-delta.log','deltaCase')
    assert len(pair)==2 and all(int(p['applied'])==20 for p in pair)
    if name=='P3':
        assert [int(p['valueMatches']) for p in pair]==[2,20]
    if name=='final':
        assert all(int(p['valueMatches'])==20 and int(p['baseMissing'])==0 for p in pair)
    print(name, 'delta matches', [int(p['valueMatches']) for p in pair])
for mode in ('chain','direct'):
    group=records('final-'+mode+'.log','auto')
    assert len(group)==3
    for row in group:
        assert row['cAckBefore']==row['cBefore']=='false'
        assert row['valueCorrect']==row['cAckAfter']=='true'
        assert 0<int(row['recoveredMs'])<=int(row['windowMs'])
        assert int(row['reconnectedMs'])>=0
    print(mode,'recovery (ms)',[int(g['recoveredMs']) for g in group])

cold=[json.loads(line) for line in (here/'cold.jsonl').read_text().splitlines()]
assert len(cold)==3
for j,row in enumerate(cold,1):
    assert row['round']==j and row['pending']==35 and row['values']==['v11','base+20',None]
    assert row['A_cold']['live']==row['A_cold']['progress']==36
    assert row['C_cold']['live']==10 and row['C_cold']['retired']==26
    assert all(s['live']==10 and s['retired']==26 for s in row['final'])
    trace=row['transport']
    assert any(e[:2]==['cut','sync'] for e in trace)
    receipts={e[2] for e in trace if e[:2]==['no_reply','reply'] and e[4]==0}
    assert len(receipts)==35 and receipts=={e[2] for e in trace if e[:2]==['open','reply'] and e[4]==1}
    assert sum(e[4]==0 for e in trace if e[1]=='reply')==35
    for phase in ('no_reply','open'):
        assert receipts == {e[2] for e in trace if e[:2]==[phase,'sync']}
        assert all(e[3]==19 for e in trace if e[:2]==[phase,'reply'])
    print('round',j,'cold starts (s)',row['first_recovery_s'],row['ack_recovery_s'],
          'forwarded frames (B)',[sum(e[3] for e in trace if e[0]==phase and e[1]=='sync')
                                   for phase in ('no_reply','open')])
for name in ('P3','final'):
    with (here/(name+'-storage.csv')).open(encoding='utf8',newline='') as f:
        costs=list(csv.DictReader(f))
    assert [int(x['writes']) for x in costs]==[3,50,200,500,500]
    for x in costs[:-1]:
        assert int(x['visible'])==3
        assert int(x['pending'])==int(x['live'])==(int(x['writes']) if name=='final' else 3)
    assert int(costs[-1]['live'])==3 and int(costs[-1]['pending'])==0
    if name=='final': assert int(costs[-1]['retired'])==497
model=json.loads(subprocess.check_output([sys.executable,'-B',Path(__file__).with_name('model.py')]))
if record:
    (here/'model.json').write_text(json.dumps(model,indent=2)+'\n')
assert json.loads((here/'model.json').read_text())==model
print('State exploration',model['model'])
log=(here/'final-build.log').read_text()
assert 'BUILD SUCCESS' in log
assert all(f'Tests run: {n}, Failures: 0, Errors: 0, Skipped: 0' in log for n in (42,11))
print('All checks passed.')
