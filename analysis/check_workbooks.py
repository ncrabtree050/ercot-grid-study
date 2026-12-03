"""Reconcile source units and calculate the demand context from the original workbooks."""
import argparse
import csv
from collections import defaultdict
from pathlib import Path
from statistics import mean
from openpyxl import load_workbook

p = argparse.ArgumentParser(description=__doc__)
p.add_argument("source",type=Path,help="Folder containing the two ERCOT workbooks")
args = p.parse_args()
root = Path(__file__).resolve().parents[1]
w = load_workbook(args.source/"IntGenbyFuel2025.xlsx",read_only=True,data_only=True)
rows = list(w["Summary"].values)
hdr = next(i for i,r in enumerate(rows) if "Energy, GWh" in r)
col = rows[hdr].index("Energy, GWh")
total_col = rows[hdr].index("Total")
totals = {r[col]:r[total_col] for r in rows[hdr+1:hdr+11]}
generation = defaultdict(float)
with (root/"evidence/energy_weather_hourly.csv").open(newline="") as f:
    for r in csv.DictReader(f):
        generation[r["fuel_type"]] += float(r["energy_mw"])/1000
assert generation.keys() == totals.keys()
for fuel,gwh in totals.items():
    assert abs(gwh-generation[fuel]) < 0.00001, fuel
print("All ten annual fuel totals reconcile after converting hourly MWh to GWh.")
w.close()
w = load_workbook(args.source/"Hourly_Load_2025.xlsx",read_only=True,data_only=True)
data = iter(w.active.values)
fields = next(data)
zones = fields[1:]
groups = defaultdict(list)
for r in data:
    if isinstance(r[0],str) and isinstance(r[-1],(int,float)):
        for zone,value in zip(zones,r[1:]):
            if isinstance(value,(int,float)):
                groups[(r[0][:2],zone)].append((value,r[0]))
with (root/"docs/regional_load.csv").open("w",newline="",encoding="utf-8") as f:
    writer=csv.writer(f)
    writer.writerow(["month","zone","n_hours","mean_load_mw","peak_load_mw","peak_hour_ending"])
    for (month,zone),v in sorted(groups.items()):
        peak,stamp=max(v)
        writer.writerow([f"2025-{month}",zone,len(v),round(mean(x for x,_ in v),3),round(peak,3),stamp])
print("System peak (MW, hour ending):",max(x for (month,zone),v in groups.items() if zone=="ERCOT" for x in v))
