"""Measure in-memory feature aggregation on real and repeated regional batches."""
import json,os,platform,time,statistics
from concurrent.futures import ThreadPoolExecutor
import numpy as np
import pandas as pd
from ingest import ROOT,ZONES
def main():
    df=pd.read_csv(ROOT/"history/hourly.csv.gz")
    # One float64 demand cell per zone-hour. Every repetition traverses every cell.
    matrix=np.ascontiguousarray(df[ZONES].to_numpy(),dtype="float64")
    def aggregate(rep):
        # Small deterministic load offset identifies a synthetic scenario.
        scenario=matrix+(rep%17)*0.1
        return scenario.sum(axis=0),scenario.max(axis=0)
    runs=[]
    for copies in [1,240,1200]:
        durations=[];checksum=0
        for trial in range(3):
            start=time.perf_counter()
            with ThreadPoolExecutor(max_workers=4) as pool: chunks=list(pool.map(aggregate,range(copies)))
            checksum=sum(float(s.sum()) for s,m in chunks)
            durations.append(time.perf_counter()-start)
        expected=matrix.sum()*copies+matrix.size*sum(i%17*.1 for i in range(copies))
        assert np.isclose(checksum,expected)
        runs.append(dict(copies=copies,rows=matrix.size*copies,bytes=matrix.nbytes*copies,seconds=durations,median=statistics.median(durations)))
    receipt=dict(cpu=platform.processor(),logical_cpus=os.cpu_count(),workers=4,python=platform.python_version(),numpy=np.__version__,runs=runs)
    (ROOT/"history/benchmark.json").write_text(json.dumps(receipt,indent=2))
    print([(r["rows"],round(r["bytes"]/2**30,2),round(r["median"],3)) for r in runs])
if __name__=="__main__":main()

