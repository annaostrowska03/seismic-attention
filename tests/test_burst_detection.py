"""Production detector/state/attribution and experimental scoring contract."""
import pickle
from dataclasses import replace

import numpy as np
import pytest
from scipy.stats import poisson, nbinom

from seismic_attention.burst_detection import (Burst, BurstDetector, BurstMachine, Config,
                                               METHODS, Quake, ScoreEngine, attribute)
import experiment_burst_detection as exp


def test_historical_blocks_no_overlap_and_count_distributions():
    scorer = ScoreEngine(5, long_minutes=10)
    # First two disjoint historical sums are 0 and 10; the STA is 20.
    seq = [0]*5 + [2]*5 + [4]*5
    values = [scorer.step(i, n) for i, n in enumerate(seq)]
    assert all(v is None for v in values[:-1])
    v = values[-1]
    assert v.eligible
    assert v.sta_lta == pytest.approx((4+.2)/(1+.2))
    assert v.poisson == pytest.approx(-np.log10(poisson.sf(19,5)))
    # mean 5, population variance 25 => r=1.25
    r = 25/20
    assert v.nb == pytest.approx(-np.log10(nbinom.sf(19,r,r/(r+5))))
    assert v.ewma > 0
    with pytest.raises(ValueError):
        scorer.step(16, 1)


def test_confirm_hysteresis_peak_and_end():
    m = BurstMachine(Config("nb",5,4))
    scores = [5,0,5,6,1,3,1,1,1]
    counts = [2,0,5,9,20,8,90,90,90]
    updates = [m.step(i,n,s,True) for i,(n,s) in enumerate(zip(counts,scores))]
    assert updates[3].started.start == 2 and updates[3].started.detected_at == 3
    assert all(u.ended is None for u in updates[:-1])
    b=updates[-1].ended
    assert (b.end,b.observed_until,b.posts,b.peak_minute,b.peak_count)==(5,8,42,4,20)
    assert m.open_burst() is None


def test_immediate_quiet_and_censored():
    m=BurstMachine(Config("nb",5,4))
    m.step(0,5,6,True)
    m.step(1,7,6,True)
    assert m.open_burst().end is None
    m.step(2,100,0,False)
    m.step(3,100,0,False)
    b=m.step(4,100,0,False).ended
    assert b.end==1 and b.posts==12 and b.peak_count==7


@pytest.mark.parametrize("method", METHODS)
def test_experiment_equals_production_and_pickle(method):
    rng=np.random.default_rng(42)
    x=rng.poisson(.5,1000)
    x[400:410]+=20
    x[780:785]+=10
    c=Config(method,5,3)
    a=exp.scores_for(x,10,5)
    fast=exp.run_machine(x,10,a[0][METHODS.index(method)],a[1],c)
    d=BurstDetector(c)
    expected=[]
    for i,n in enumerate(x):
        if i==405:
            d=pickle.loads(pickle.dumps(d))
        u=d.step(10+i,n)
        if u.ended is not None:
            expected.append(u.ended)
    if d.open_burst() is not None:
        expected.append(d.open_burst())
    assert fast==expected and fast


def test_prefix_invariance_and_low_count_gate():
    s=ScoreEngine(5)
    for i in range(300):
        s.step(i,0)
    p=pickle.loads(pickle.dumps(s))
    assert s.step(300,1)==p.step(300,1)
    assert not p.step(301,1).eligible
    with pytest.raises(ValueError):
        s.step(301,-1)


def test_attribution_ambiguity_and_delay():
    b=Burst(100,101,None,101,100,20,25)
    q1=Quake("a",99*60+30)
    q2=Quake("b",98*60)
    future=Quake("c",100*60+1)
    assert attribute(b,[future]).status=="unmatched"
    a=attribute(b,[q1,future])
    assert a.earthquake_id=="a" and a.delay_minutes==pytest.approx(1.5)
    assert attribute(b,[q1,q2],{"a":3,"b":3}).status=="ambiguous"
    assert attribute(b,[q1,q2],{"a":3,"b":1}).earthquake_id=="a"
    # End/peak updates cannot change the confirmed attribution.
    assert a==attribute(replace(b,end=150,peak_minute=130),[q1,future])


def test_control_and_injections_not_false_positive_labels():
    first=1
    mask=exp.control_mask(first,6000,[Quake("x",3000*60)],0,6001)
    assert not mask[2999] and not mask[3059] and mask[3060]
    assert not mask[100]  # warmup
    plan=exp.injection_plan(mask,first,seed=1,n=3)
    x=np.zeros(len(mask),dtype=int)
    y=exp.inject(x,first,plan)
    assert y.sum()==sum(p["added"] for p in plan) and x.sum()==0
    b=Burst(2000,2001,2005,2008,2002,10,20)
    result,_=exp.injection_results([b],[b],[dict(start=2000,added=8,duration=5)])
    assert result["synthetic_recall"]==1 and result["synthetic_new_recall"]==0


def test_reaction_table_and_unmatched():
    b=Burst(100,101,104,107,101,10,30)
    q=[Quake("a",99*60),Quake("other",102*60),Quake("none",120*60)]
    import pandas as pd
    metrics, alarms, reactions=exp.real_results([b],q,exp.Evidence(pd.DataFrame(
        columns=["id","minute_end","author","no_bots","human"])),"human",Config("nb",5,3),0,200)
    assert metrics["fraction_15"]==pytest.approx(1/3)
    assert alarms[0]["earthquake_id"]=="a"
    assert reactions[1]["status"]=="ongoing" and reactions[2]["delay_minutes"] is None
