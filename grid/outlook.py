"""Issue regional forecasts using only observations available at run time."""
from concurrent.futures import ThreadPoolExecutor
from io import StringIO
import json
import numpy as np
import pandas as pd
import requests
from forecast import VARS,features
from ingest import ZONES,TZ,ROOT
from live import write_json
ZONE_COLS=dict(zip("COAST EAST FAR_WEST NORTH NORTH_C SOUTHERN SOUTH_C WEST".split(),ZONES))

def fetch_day(day):
    url=day.strftime("https://www.ercot.com/content/cdr/html/%Y%m%d_actual_loads_of_weather_zones.html")
    r=requests.get(url,timeout=18);r.raise_for_status()
    df=pd.read_html(StringIO(r.text),header=0)[0]
    df.columns=[str(k).upper().strip().replace(" ","_") for k in df]
    he=df.HOUR_ENDING.astype(str).str.strip()
    hour=pd.to_numeric(he.str.replace("*","",regex=False),errors="coerce")
    valid=hour.between(100,2400)&hour.mod(100).eq(0)
    stamp=pd.to_datetime(df.OPER_DAY,errors="coerce")+pd.to_timedelta(hour/100-1,unit="h")
    df.index=stamp.dt.tz_localize(TZ,ambiguous=~he.str.contains("*",regex=False),nonexistent="NaT").dt.tz_convert("UTC")
    df=df.loc[valid.to_numpy() & df.index.notna()].rename(columns=ZONE_COLS)
    return df[ZONES].apply(pd.to_numeric,errors="coerce").dropna()

def predict(frame,issued):
    coeff=json.loads((ROOT/"history/model.json").read_text())["coefficients"]
    latest=frame.dropna(subset=ZONES).index.max()
    if latest is pd.NaT or issued-latest>pd.Timedelta(hours=4):raise ValueError("Regional load observations are stale")
    start=issued.ceil("h");target=pd.date_range(start,periods=24,freq="h")
    grid=frame.reindex(pd.date_range(start-pd.Timedelta(hours=216),target[-1],freq="h"))
    result={"issued":issued.isoformat(),"last_observed":latest.isoformat(),"hours":[t.isoformat() for t in target],"zones":{}}
    for z in ZONES:
        # features() requires a label for its historical path. Supply a placeholder
        # only at future targets; every feature lag is at least 25 hours.
        values=grid[z].copy();values.loc[target]=0
        f=features(grid,values).reindex(target)
        if f[VARS].isna().any().any():raise ValueError("Incomplete lag history for "+z)
        beta=np.array(coeff[z]);result["zones"][z]=np.maximum(0,beta[0]+f[VARS].to_numpy()@beta[1:]).round().astype(int).tolist()
    return result

def main():
    now=pd.Timestamp.now(tz="UTC");today=now.tz_convert(TZ).normalize()
    days=pd.date_range(end=today,periods=10,freq="D")
    frames=[]
    def try_day(day):
        try:return fetch_day(day)
        except (ValueError,KeyError,requests.RequestException):return None
    with ThreadPoolExecutor(max_workers=3) as pool:
        frames=[s for s in pool.map(try_day,days) if s is not None and not s.empty]
    if not frames:raise ValueError("No recent ERCOT regional observations")
    f=pd.concat(frames).sort_index();f=f.loc[~f.index.duplicated(keep="last") & ((f.index+pd.Timedelta(hours=1))<=now)]
    cache=ROOT/"history/recent-zones.csv"
    if cache.exists():
        old=pd.read_csv(cache,index_col="utc",parse_dates=True)
        f=pd.concat([old,f]).sort_index(kind="stable")
        f=f[~f.index.duplicated(keep="last")]
    f=f.loc[now-pd.Timedelta(days=12):now]
    temp=cache.with_suffix(".pending")
    f.rename_axis("utc").to_csv(temp)
    temp.replace(cache)
    # Use weather released before now. The historical evaluation used lagged temperatures.
    url="https://api.open-meteo.com/v1/forecast"
    response=requests.get(url,params={"latitude":"29.76,32.78,29.42,31.50","longitude":"-95.37,-96.80,-98.49,-101.50","past_days":10,"forecast_days":1,"hourly":"temperature_2m","timeformat":"unixtime","timezone":"UTC"},timeout=25)
    response.raise_for_status();places=response.json()
    weather=pd.concat([pd.Series(p["hourly"]["temperature_2m"],index=pd.to_datetime(p["hourly"]["time"],unit="s",utc=True)) for p in places],axis=1).mean(axis=1)
    f["temp_c"]=weather.reindex(f.index)
    write_json(ROOT/"docs/data/outlook.json",predict(f,now))
if __name__=="__main__":main()

