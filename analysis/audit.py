"""Audit the published holdout predictions. Uses only the Python standard library."""
import argparse
import csv
import json
import math
from collections import Counter, defaultdict
from pathlib import Path
from statistics import mean

ROOT = Path(__file__).resolve().parents[1]
CUTOFF = "2025-10-01 00:00:00"


def read(folder, name):
    with (folder / (name + ".csv")).open(newline="", encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))


def errors(pairs):
    observed, predicted = zip(*pairs)
    residuals = [a - b for a, b in pairs]
    sse = sum(x*x for x in residuals)
    avg = mean(observed)
    return dict(mae=mean(map(abs, residuals)), rmse=math.sqrt(sse/len(pairs)),
                r2=1-sse/sum((a-avg)**2 for a in observed), n=len(pairs))


def build(folder):
    energy = read(folder, "energy_weather_hourly")
    reg = read(folder, "regression_predictions")
    clf = read(folder, "classification_predictions")
    metrics = {r["metric"]: r["value"] for r in read(folder, "validation_metrics")}
    assert metrics["train_end_exclusive"] == CUTOFF
    def key(r):
        return r["timestamp"], r["fuel_type"]
    lookup = {key(r):float(r["energy_mw"]) for r in energy}
    assert len(lookup) == len(energy)
    for rows in (reg, clf):
        assert len({key(r) for r in rows}) == len(rows)
        assert all(r["timestamp"] >= CUTOFF and key(r) in lookup for r in rows)
    train = defaultdict(list)
    for r in energy:
        if r["timestamp"] < CUTOFF:
            train[r["fuel_type"], r["timestamp"][11:13]].append(float(r["energy_mw"]))
    refs = {k:mean(v) for k,v in train.items()}
    pairs, base, daily = defaultdict(list), defaultdict(list), defaultdict(list)
    clean = []
    for r in reg:
        stamp, fuel = key(r)
        y, p = float(r["energy_mw"]), float(r["prediction"])
        assert math.isclose(y, lookup[key(r)], abs_tol=1e-7)
        b = refs[fuel, stamp[11:13]]
        for group in (fuel, "Overall"):
            pairs[group].append((y,p))
            base[group].append((y,b))
        if stamp[11:13] != "23" and stamp[:10] not in {"2025-11-02"}:
            clean.append((y,p,b))
        daily[fuel, stamp[:10]].append((y,p))
    by_fuel = {k:dict(model=errors(v), baseline=errors(base[k])) for k,v in pairs.items()}
    cm = Counter((int(r["is_disruption"]), int(float(r["prediction"]))) for r in clf)
    assert set(cm) <= {(0,0),(0,1),(1,0),(1,1)}
    tn, fp, fn, tp = [cm[k] for k in [(0,0),(0,1),(1,0),(1,1)]]
    score = dict(true_negative=tn,false_positive=fp,false_negative=fn,true_positive=tp,
                 anomaly_precision=tp/(tp+fp),anomaly_recall=tp/(tp+fn),
                 anomaly_F1=2*tp/(2*tp+fp+fn),classification_accuracy=(tp+tn)/len(clf),
                 always_normal_accuracy=(tn+fp)/len(clf))
    pooled = by_fuel["Overall"]["model"]
    for k,v in {**score,"regression_R2":pooled["r2"],"regression_MAE":pooled["mae"],
                "regression_RMSE":pooled["rmse"]}.items():
        if not math.isclose(v,float(metrics[k]),rel_tol=1e-8):
            raise ValueError(f"{k}: prediction rows disagree with saved metric")
    return dict(joined_rows=len(energy), hours=len({k[0] for k in lookup}), dates=[min(lookup)[0],max(lookup)[0]],
                weather_missing=sum(not r["temperature"] for r in energy), regression=by_fuel,
                classification=score, classification_n=len(clf),
                auc_from_training_log=float(metrics["classification_AUC_ROC"]),
                sensitivity=dict(model=errors([(y,p) for y,p,b in clean]),
                                 baseline=errors([(y,b) for y,p,b in clean])),
                daily=[dict(fuel=f,date=d,actual=round(mean(y for y,p in rows),2),
                            model=round(mean(p for y,p in rows),2),hours=len(rows))
                       for (f,d),rows in sorted(daily.items())],
                benchmark={r["stage"]:float(r["elapsed_seconds"]) for r in read(folder,"batch_benchmark")})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input",type=Path,default=ROOT/"evidence")
    parser.add_argument("--output",type=Path,default=ROOT/"docs"/"results.js")
    args = parser.parse_args()
    result = build(args.input)
    args.output.write_text("window.GRID_RESULTS = "+json.dumps(result,allow_nan=False,separators=(",",":"))+";\n",encoding="utf-8")
    print(f"Verified {result['regression']['Overall']['model']['n']:,} regression and {result['classification_n']:,} classification predictions.")
