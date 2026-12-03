"""Materialize annual feature batches as versioned Delta tables and verify replay."""
import argparse,json
from pathlib import Path
import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable,write_deltalake
from forecast import features,VARS
from ingest import ROOT,ZONES,TZ

def build(dest):
    frame=pd.read_csv(ROOT/"history/hourly.csv.gz",index_col="utc",parse_dates=True)
    data=pd.concat([features(frame,frame[k]).assign(zone=k) for k in ZONES]).rename_axis("target_utc").reset_index()
    data["issue_utc"]=data.target_utc-pd.Timedelta(hours=24)
    data["operating_year"]=data.target_utc.dt.tz_convert(TZ).dt.year.astype("int32")
    dest.mkdir(exist_ok=True,parents=True)
    for year,grp in data.groupby("operating_year"):
        table=pa.Table.from_pandas(grp,preserve_index=False)
        if not DeltaTable.is_deltatable(str(dest)):
            write_deltalake(str(dest),table,partition_by=["operating_year"])
        else:
            dt=DeltaTable(str(dest))
            (dt.merge(table,predicate="s.zone = t.zone AND s.target_utc = t.target_utc AND s.operating_year = t.operating_year",
                     source_alias="s",target_alias="t").when_not_matched_insert_all().execute())
    dt=DeltaTable(str(dest));check=dt.to_pyarrow_table(columns=["zone","target_utc"]).to_pandas()
    if check.duplicated().any() or len(check)!=len(data):raise ValueError("Feature keys failed verification")
    print(json.dumps({"table":str(dest),"version":dt.version(),"feature_rows":len(check),"features":VARS}))
if __name__=="__main__":
    a=argparse.ArgumentParser();a.add_argument("--dest",type=Path,default=ROOT/"outputs"/"delta/features");build(a.parse_args().dest)

