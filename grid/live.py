"""Fetch published ERCOT demand and weather. Save the last good sample on failures."""
import argparse,datetime as dt,json,os,tempfile,time
from pathlib import Path
import requests
from zoneinfo import ZoneInfo
ROOT=Path(__file__).resolve().parents[1]
SOURCE="https://www.ercot.com/api/1/services/read/dashboards/supply-demand.json"
WEATHER="https://api.open-meteo.com/v1/forecast"
def samples(body):
    rows={}
    for r in body["data"]:
        if str(r.get("forecast")) not in ("0","0.0"):continue
        if r.get("epoch") is None or r.get("demand") is None:continue
        epoch=int(r["epoch"]);demand=float(r["demand"])
        if epoch>0 and 0<demand<200000:rows[epoch]={"epoch":epoch,"demand":demand}
    if not rows:raise ValueError("ERCOT returned no measured demand")
    return [rows[k] for k in sorted(rows)]
def write_json(dest,body):
    dest.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.NamedTemporaryFile("w",dir=dest.parent,delete=False,encoding="utf8") as f:
        json.dump(body,f,allow_nan=False);name=f.name
    os.replace(name,dest)
def refresh(lake=None):
    resp=requests.get(SOURCE,timeout=25);resp.raise_for_status();rows=samples(resp.json())
    body={"read_utc":dt.datetime.now(dt.timezone.utc).isoformat(),"data":rows,"source":SOURCE}
    try:
        r=requests.get(WEATHER,params={"latitude":31.85,"longitude":-102.37,"current":"temperature_2m,wind_speed_10m","timezone":"UTC","timeformat":"unixtime"},timeout=15);r.raise_for_status()
        body["odessa_weather"]=r.json()["current"]
    except (KeyError,ValueError,requests.RequestException):pass
    if lake:
        import pyarrow as pa
        from deltalake import DeltaTable,write_deltalake
        batch=pa.Table.from_pylist(rows)
        if DeltaTable.is_deltatable(str(lake)):
            DeltaTable(str(lake)).merge(batch,"t.epoch = s.epoch",source_alias="s",target_alias="t").when_matched_update_all().when_not_matched_insert_all().execute()
        else:write_deltalake(str(lake),batch)
    write_json(ROOT/"docs/data/live.json",body)
    print("Latest actual interval",dt.datetime.fromtimestamp(rows[-1]["epoch"]/1000,dt.timezone.utc))
if __name__=="__main__":
    a=argparse.ArgumentParser();a.add_argument("--lake",type=Path);a.add_argument("--watch",action="store_true");args=a.parse_args()
    while True:
        try:refresh(args.lake)
        except Exception as e:
            if not args.watch:raise
            print("Refresh failed:",type(e).__name__,flush=True)
        if not args.watch:break
        time.sleep(300)

