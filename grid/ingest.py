"""Normalize the ERCOT workbooks and the two documented temperature sources."""
import argparse
from pathlib import Path
import numpy as np
import pandas as pd

ROOT=Path(__file__).resolve().parents[1]
ZONES="COAST EAST FWEST NORTH NCENT SOUTH SCENT WEST".split()
TZ="America/Chicago"

def load_year(file,year):
    df=pd.read_excel(file).dropna(subset=["ERCOT"])
    start=pd.Timestamp(f"{year}-01-01",tz=TZ)
    end=pd.Timestamp(f"{year+1}-01-01",tz=TZ)
    clock=pd.date_range(start,end,freq="h",inclusive="left")
    if len(clock)!=len(df): raise ValueError(f"Incomplete workbook {file}")
    # ERCOT publishes ordered hour-ending intervals. Check each operating day's row count.
    day=pd.to_datetime(df.iloc[:,0].astype(str).str[:10],format="mixed").dt.date
    if not np.array_equal(day.to_numpy(),clock.date):
        raise ValueError(f"Operating date or row order differs in {file}")
    df.index=clock.tz_convert("UTC")
    return df[ZONES+["ERCOT"]].astype(float)

def fuel_year(file):
    sheets=pd.read_excel(file,sheet_name="Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split())
    result=[]
    for df in sheets.values():
        sub=df[df.Fuel.isin(["Wind","Solar"])]
        for (date,fuel),g in sub.groupby(["Date","Fuel"]):
            row=g.iloc[0]; sums={}
            for label,val in row.iloc[4:].items():
                if pd.isna(val): continue
                hh,mm=map(int,str(label).split()[0].split(":")[:2])
                hour=(((hh*60+mm) or 1440)-1)//60
                stamp=pd.Timestamp(date)+pd.Timedelta(hours=hour)
                utc=stamp.tz_localize(TZ,ambiguous="DST" in str(label),nonexistent="NaT")
                if pd.isna(utc): continue
                utc=utc.tz_convert("UTC")
                sums[utc]=sums.get(utc,0)+val
            if abs(sum(sums.values())-row["Total"])>0.1: raise ValueError((date,fuel,"energy reconciliation"))
            result.extend((t,fuel,v) for t,v in sums.items())
    return pd.DataFrame(result,columns=["utc","fuel","mwh"]).pivot(index="utc",columns="fuel",values="mwh")

def main():
    p=argparse.ArgumentParser();p.add_argument("folder",type=Path);a=p.parse_args()
    loads=pd.concat([load_year(a.folder/f"Native_Load_{y}.xlsx",y) for y in range(2018,2026)])
    fuels=pd.concat([fuel_year(a.folder/f"IntGenbyFuel{y}.xlsx") for y in range(2023,2026)])
    temp=pd.read_csv(a.folder/"temperature.csv").iloc[:,:2]
    temp.columns=["timestamp","temperature"]
    # Archive timestamp follows the hour-ending load convention. Discard ambiguous local stamps.
    def convert(t):
        return t.dt.tz_localize(TZ,ambiguous="NaT",nonexistent="NaT").dt.tz_convert("UTC")
    temp.index=convert(pd.to_datetime(temp.timestamp,format="mixed")-pd.Timedelta(hours=1))
    hist=temp.temperature.loc[~temp.index.duplicated() & temp.index.notna()]
    legacy=pd.read_csv(ROOT/"evidence/energy_weather_hourly.csv")
    legacy=legacy.loc[legacy.fuel_type.eq("Wind")].copy()
    legacy.index=convert(pd.to_datetime(legacy.timestamp))
    hist=pd.concat([hist,legacy.loc[legacy.index.notna() & (legacy.index>=pd.Timestamp("2025-01-01",tz=TZ)),"temperature"]])
    out=loads.join(fuels).join(hist[~hist.index.duplicated()].rename("temp_c"))
    out.index.name="utc";out.to_csv(ROOT/"history/hourly.csv.gz",float_format="%.5f",compression={"method":"gzip","mtime":0})
    print(len(out),out.notna().sum().to_dict())
if __name__=="__main__":main()

