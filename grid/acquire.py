"""Acquire pinned public mirrors for the archive rebuild. Add the two 2025 workbooks locally."""
from pathlib import Path
from io import StringIO
from urllib.parse import quote
import argparse,pandas as pd,requests
LOAD="https://raw.githubusercontent.com/uzzal2200/-Electricity-Load-Forecasting-/e28056115a05c9dee505cdbba836030e66e1ac19/Data/"
FUEL="https://raw.githubusercontent.com/lukektan917/AC209a-Carbon-Intensity/601478b77576b68825f347f1d6a4a980b63cd094/clara/raw/"
def get(url):
    r=requests.get(url,timeout=120);r.raise_for_status();return r
if __name__=="__main__":
    a=argparse.ArgumentParser();a.add_argument("folder",type=Path);folder=a.parse_args().folder
    folder.mkdir(exist_ok=True,parents=True)
    for year in range(2018,2025):
        name=f"Native_Load_{year}.xlsx";(folder/name).write_bytes(get(LOAD+quote("Load data/"+name)).content)
    for year in (2023,2024):
        name=f"IntGenbyFuel{year}.xlsx";(folder/name).write_bytes(get(FUEL+name).content)
    weather=pd.read_csv(StringIO(get(LOAD+"Final_dataset_ERCOT_v2.csv").text),usecols=["timestamp","tmpc"])
    weather.to_csv(folder/"temperature.csv",index=False)
    print("Also place Native_Load_2025.xlsx and IntGenbyFuel2025.xlsx in this folder.")

