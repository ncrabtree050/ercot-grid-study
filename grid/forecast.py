"""Fit zone-specific autoregressions, with identical inputs for Spark and local solvers."""
import argparse,json,time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import numpy as np
import pandas as pd
from ingest import ROOT,ZONES,TZ

VARS=["lag25","lag48","lag168","weekly_mean","temp48","heat48","hour_sin","hour_cos","season_sin","season_cos","weekend"]
def features(frame,series):
    idx=frame.index.tz_convert(TZ)
    out=pd.DataFrame(index=frame.index)
    out["lag25"]=series.shift(25);out["lag48"]=series.shift(48);out["lag168"]=series.shift(168)
    out["weekly_mean"]=series.shift(25).rolling(168).mean()
    # Prior observations only. Missing historical weather uses an explicit constant.
    out["temp48"]=frame.temp_c.shift(48).fillna(18)
    out["heat48"]=(out.temp48-20).clip(lower=0)
    for name,angle in [("hour",idx.hour*2*np.pi/24),("season",idx.dayofyear*2*np.pi/365.25)]:
        out[name+"_sin"]=np.sin(angle);out[name+"_cos"]=np.cos(angle)
    out["weekend"]=(idx.dayofweek>=5).astype(float)
    out["actual"]=series
    return out.dropna()
def score(a,b):
    e=a-b
    return {"mae":round(float(np.abs(e).mean()),2),"rmse":round(float(np.sqrt((e**2).mean())),2),"bias":round(float((-e).mean()),2),"n":len(e)}
def fit(frame,name,spark=None):
    f=features(frame,frame[name])
    # Embargo the final 24 hours before the earliest evaluation forecast issue.
    tr=f[f.index<pd.Timestamp("2023-12-31",tz=TZ)]
    if spark is None:
        X=np.column_stack([np.ones(len(tr)),tr[VARS]])
        beta=np.linalg.lstsq(X,tr.actual,rcond=None)[0]
    else:
        from pyspark.ml.regression import LinearRegression
        from pyspark.ml.feature import VectorAssembler
        ds=spark.createDataFrame(tr[VARS+["actual"]].reset_index(drop=True)).repartition(4)
        ds=VectorAssembler(inputCols=VARS,outputCol="features").transform(ds)
        model=LinearRegression(labelCol="actual",solver="normal",regParam=0.0).fit(ds)
        beta=np.r_[model.intercept,model.coefficients.toArray()]
    test=f.loc[f.index>=pd.Timestamp("2024-01-01",tz=TZ)].copy()
    test["model"]=(beta[0]+test[VARS].to_numpy()@beta[1:]).clip(0)
    return name,test[["actual","model","lag168"]],list(beta)
def main():
    p=argparse.ArgumentParser();p.add_argument("--engine",choices=["local","spark"],default="local");args=p.parse_args()
    frame=pd.read_csv(ROOT/"history/hourly.csv.gz",index_col="utc",parse_dates=True)
    assert frame.index.is_unique and (frame.index.to_series().diff().dropna()==pd.Timedelta(hours=1)).all()
    tic=time.perf_counter()
    names=ZONES+["Wind","Solar"]
    if args.engine=="spark":
        from pyspark.sql import SparkSession
        spark=SparkSession.builder.appName("ERCOT day ahead").getOrCreate()
        fitted=[fit(frame,k,spark) for k in names];spark.stop()
    else:
        with ThreadPoolExecutor(max_workers=4) as pool: fitted=list(pool.map(lambda k:fit(frame,k),names))
    out=ROOT/"docs/data";out.mkdir(exist_ok=True)
    hist=frame.copy();hist.index=hist.index.tz_convert(TZ)
    month=hist.resample("MS").mean(); year=hist.resample("YS").max()
    history={str(y):{k:[round(v) if pd.notna(v) else None for v in month.loc[str(y),k]] for k in ZONES+["ERCOT","Wind","Solar"]} for y in range(2018,2026)}
    summary={"history":history,"hours":len(frame),"zones":ZONES,"years":list(range(2018,2026)),"engine":args.engine,"metrics":{},"net":{},"peak":{}}
    summary["fit_seconds"]=round(time.perf_counter()-tic,3)
    preds={k:t for k,t,b in fitted}
    weights=hist.loc["2023",ZONES].mean()/hist.loc["2023",ZONES].mean().sum()
    weights=weights.to_dict()
    both=preds["Wind"].add(preds["Solar"])
    for y in (2024,2025):
        selected=lambda f:f[f.index.tz_convert(TZ).year==y]
        summary["metrics"][str(y)]={}
        daily={}
        for k in names:
            t=selected(preds[k]);metric={"model":score(t.actual,t.model),"week":score(t.actual,t.lag168)}
            summary["metrics"][str(y)][k]=metric
        for k in ZONES:
            f=selected(preds[k]).join(both,rsuffix="_renew")
            f["net_model"]=f.model-weights[k]*f.model_renew
            f["net_actual"]=f.actual-weights[k]*f.actual_renew
            summary["net"][str(y)+k]=score(f.net_actual,f.net_model)
            for date,g in f.groupby(f.index.tz_convert(TZ).strftime("%Y-%m-%d")):
                daily.setdefault(date,{})[k]=g[["actual","model","lag168","net_actual","net_model"]].round().astype(int).values.tolist()
                daily[date]["hours"]=g.index.tz_convert(TZ).strftime("%H:%M %Z").tolist()
        for m in range(1,13):
            ym=f"{y}-{m:02}";part={k:v for k,v in daily.items() if k.startswith(ym)}
            (out/f"{ym}.js").write_text("window.GRID_MONTH="+json.dumps(part,separators=(",",":"))+";",encoding="utf8")
        total=pd.concat([selected(preds[k]) for k in ZONES]).sort_index()
        summary["metrics"][str(y)]["pooled"]={"model":score(total.actual,total.model),"week":score(total.actual,total.lag168)}
        peak=hist.loc[str(y),"ERCOT"].idxmax();summary["peak"][str(y)]=[str(peak),round(hist.loc[peak,"ERCOT"])]
    summary["weights"]=weights
    (out/"summary.js").write_text("window.GRID="+json.dumps(summary,allow_nan=False,separators=(",",":"))+";",encoding="utf8")
    (ROOT/"history/model.json").write_text(json.dumps({"features":VARS,"coefficients":{k:b for k,t,b in fitted},"share":weights},indent=2))
    print("Fit seconds",summary["fit_seconds"],"2025 pooled",summary["metrics"]["2025"]["pooled"])
if __name__=="__main__":main()

