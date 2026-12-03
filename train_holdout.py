#!/usr/bin/env python3
"""Historical ERCOT batch used for the saved chronological holdout results.

Place IntGenbyFuel2025.xlsx beside this file and run python train_holdout.py.
Outputs use legacy field names; hourly generation is MWh. See README.md
for known interval alignment limitations and the offline audit.
"""

# Standard library and data processing
import csv
import time
from pathlib import Path

import pandas as pd
import requests
from datetime import timedelta

# PySpark SQL, window functions, ML pipeline, and evaluation metrics
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, to_timestamp, date_trunc, avg, abs as spark_abs,
    when, count, sum as spark_sum, stddev, dayofweek, hour, weekofyear,
    broadcast, rand, round as spark_round
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType, IntegerType
)
from pyspark.sql.window import Window
from pyspark.sql.functions import lag as spark_lag, max as spark_max, format_string
from pyspark.ml import Pipeline
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.feature import VectorAssembler, StringIndexer
from pyspark.ml.evaluation import (
    RegressionEvaluator,
    BinaryClassificationEvaluator,
    MulticlassClassificationEvaluator
)
from pyspark.ml.functions import vector_to_array

# ── Display helper ─────────────
# Wraps df.show() so the rest of the script can call display(df) uniformly.
# In a Jupyter environment, swap this for IPython.display for richer tables.
def display(df):
    """Prints a Spark DataFrame to console."""
    df.show(truncate=False)

# ── Create Spark session ──
# Initializes a local Spark session for distributed data processing.
# In a cluster environment, this connects to the existing Spark cluster.
PROGRAM_STARTED = time.perf_counter()
PROJECT_DIR = Path(__file__).resolve().parent
EXPORT_DIR = PROJECT_DIR / "outputs"
EXPORT_DIR.mkdir(exist_ok=True)
# Set this cutoff BEFORE analyzing results. October-December are held out.
TRAIN_CUTOFF = "2025-10-01 00:00:00"

spark = SparkSession.builder \
    .appName("ERCOT Weather-Energy Disruption Pipeline") \
    .getOrCreate()

print("All imports loaded successfully.")
print(f"Spark version: {spark.version}")

# ═══════════════════════════════════════════════════════════════════
# STEP 1: Load and Unpivot ERCOT xlsx
#
# The ERCOT xlsx contains 12 monthly sheets, each with one row per day
# per fuel type and 96 columns representing 15-minute intervals.
# We melt this wide format into long format (timestamp, fuel_type, energy_mw)
# for easier downstream processing.
# ═══════════════════════════════════════════════════════════════════

XLSX_PATH = str(PROJECT_DIR / "IntGenbyFuel2025.xlsx")
MONTH_SHEETS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
                "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

def parse_interval_to_offset(interval_str):
    """Convert an interval end-time label (e.g. '0:15') to the interval START
    as a timedelta by subtracting 15 minutes. Handles DST/STD suffixes."""
    s = str(interval_str).split("(")[0].strip()
    parts = s.split(":")
    h, m = int(parts[0]), int(parts[1])
    return timedelta(hours=h, minutes=m) - timedelta(minutes=15)

all_dfs = []
for sheet in MONTH_SHEETS:
    print(f"  Reading sheet: {sheet}...")
    df = pd.read_excel(XLSX_PATH, sheet_name=sheet, engine="openpyxl")
    df["Date"] = pd.to_datetime(df["Date"])
    df = df.drop(columns=["Settlement Type", "Total"])
    id_cols = ["Date", "Fuel"]
    interval_cols = [c for c in df.columns if c not in id_cols]
    df_long = df.melt(
        id_vars=id_cols, value_vars=interval_cols,
        var_name="interval_end", value_name="energy_mw"
    )
    df_long["interval_offset"] = df_long["interval_end"].apply(parse_interval_to_offset)
    df_long["timestamp"] = df_long["Date"] + df_long["interval_offset"]
    df_long = df_long.rename(columns={"Fuel": "fuel_type"})
    df_long = df_long[["timestamp", "fuel_type", "energy_mw"]]
    all_dfs.append(df_long)

energy_pdf = pd.concat(all_dfs, ignore_index=True)
energy_pdf = energy_pdf.dropna(subset=["energy_mw"])

energy_df = spark.createDataFrame(energy_pdf)
energy_df = energy_df.withColumn("timestamp", to_timestamp(col("timestamp")))

display(energy_df.limit(20))
print(f"\nTotal rows:        {energy_df.count()}")
print(f"Date range:        {energy_pdf['timestamp'].min()}  →  {energy_pdf['timestamp'].max()}")
print(f"Fuel types:        {sorted(energy_pdf['fuel_type'].unique().tolist())}")
energy_df.printSchema()
t_energy_ready = time.perf_counter()

# ═══════════════════════════════════════════════════════════════════
# STEP 2: Fetch Texas Weather from Open-Meteo (free public API)
#
# Fetches hourly historical weather for 4 Texas load centers representing
# ERCOT's major demand areas. The Open-Meteo Archive API provides free
# historical weather data without authentication.
# Variables: temperature, wind speed/gust, solar radiation, precipitation,
# humidity, and cloud cover.
# ═══════════════════════════════════════════════════════════════════

# Four Texas cities representing ERCOT's major load centers
CITIES = [
    ("Houston",      29.76,  -95.37),
    ("Dallas",       32.78,  -96.80),
    ("San Antonio",  29.42,  -98.49),
    ("West Texas",   31.50, -101.50),
]
WEATHER_VARS = ("temperature_2m,wind_speed_10m,wind_gusts_10m,"
                "shortwave_radiation,precipitation,"
                "relative_humidity_2m,cloud_cover")

min_ts = energy_df.agg({"timestamp": "min"}).collect()[0][0]
max_ts = energy_df.agg({"timestamp": "max"}).collect()[0][0]
start_date = str(min_ts)[:10]
end_date   = str(max_ts)[:10]
print(f"Fetching weather {start_date} → {end_date} for {len(CITIES)} Texas cities")

all_weather_pdfs = []
for city_name, lat, lon in CITIES:
    print(f"  Fetching {city_name} (lat={lat}, lon={lon})...")
    url = "https://archive-api.open-meteo.com/v1/archive"
    params = {
        "latitude":  lat,
        "longitude": lon,
        "start_date": start_date,
        "end_date":   end_date,
        "hourly":     WEATHER_VARS,
        "timezone":   "America/Chicago",
    }
    resp = requests.get(url, params=params, timeout=120)
    resp.raise_for_status()
    data = resp.json()
    hourly = data["hourly"]
    city_pdf = pd.DataFrame({
        "city_name":        city_name,
        "latitude":         lat,
        "longitude":        lon,
        "timestamp":        hourly["time"],
        "temperature":      hourly["temperature_2m"],
        "wind_speed":       hourly["wind_speed_10m"],
        "wind_gust":        hourly["wind_gusts_10m"],
        "solar_irradiance": hourly["shortwave_radiation"],
        "precipitation":    hourly["precipitation"],
        "humidity":         hourly["relative_humidity_2m"],
        "cloud_cover":      hourly["cloud_cover"],
    })
    all_weather_pdfs.append(city_pdf)

weather_pdf = pd.concat(all_weather_pdfs, ignore_index=True)
weather_df = spark.createDataFrame(weather_pdf)
weather_df = weather_df.withColumn("timestamp", to_timestamp(col("timestamp")))

display(weather_df.limit(20))
print(f"\nTotal weather rows: {weather_df.count()}")
print(f"Cities:             {weather_pdf['city_name'].unique().tolist()}")
weather_df.printSchema()
t_weather_ready = time.perf_counter()

# ═══════════════════════════════════════════════════════════════════
# STEP 3: Align Timestamps and Join
#
# Energy data is at 15-min granularity; weather is hourly.
# We aggregate energy to hourly sums per fuel type, average weather
# across the 4 cities, then join on timestamp.
# ═══════════════════════════════════════════════════════════════════

# Average weather variables across all 4 cities for each hour
weather_avg = weather_df.groupBy("timestamp").agg(
    avg("temperature").alias("temperature"),
    avg("wind_speed").alias("wind_speed"),
    avg("wind_gust").alias("wind_gust"),
    avg("solar_irradiance").alias("solar_irradiance"),
    avg("precipitation").alias("precipitation"),
    avg("humidity").alias("humidity"),
    avg("cloud_cover").alias("cloud_cover"),
)

# Aggregate 15-min energy readings into hourly sums per fuel type
energy_hourly = (
    energy_df
    .withColumn("hour_ts", date_trunc("hour", col("timestamp")))
    .groupBy("hour_ts", "fuel_type")
    .agg(spark_sum("energy_mw").alias("energy_mw"))
    .withColumnRenamed("hour_ts", "timestamp")
)

joined_df = energy_hourly.join(
    weather_avg,
    energy_hourly["timestamp"] == weather_avg["timestamp"],
    "left"
).drop(weather_avg["timestamp"])

display(joined_df.limit(20))
print(f"\nTotal joined rows:    {joined_df.count()}")
null_weather = joined_df.filter(col("temperature").isNull()).count()
print(f"Rows with null weather: {null_weather}")
joined_df.printSchema()
t_join_ready = time.perf_counter()

# ═══════════════════════════════════════════════════════════════════
# STEP 4: Detect Energy Disruptions (Hourly Climatology z-score)
#
# For each fuel type × hour-of-day, compute the mean and std dev of
# energy output using ONLY the training period. A disruption is flagged when the
# z-score (actual − mean) / std exceeds ±2σ, meaning the energy output
# deviates more than 2 standard deviations from the seasonal norm.
# This approach removes diurnal (time-of-day) patterns from the baseline.
# ═══════════════════════════════════════════════════════════════════

# Avoid leakage: calculate expected generation ONLY on earlier training data.
# The validation period (Oct-Dec 2025) is never used to build the baseline.
climatology = (
    joined_df.filter(col("timestamp") < to_timestamp(lit(TRAIN_CUTOFF)))
    .withColumn("hour_of_day", hour(col("timestamp")))
    .groupBy("fuel_type", "hour_of_day")
    .agg(
        avg("energy_mw").alias("hourly_expected_mw"),
        stddev("energy_mw").alias("hourly_std_mw")
    )
)

disruption_base = joined_df.withColumn("hour_of_day", hour(col("timestamp")))
disruption_df = disruption_base.join(
    climatology, ["fuel_type", "hour_of_day"], "left"
)

disruption_df = disruption_df.withColumn(
    "z_score",
    when(
        (col("hourly_std_mw").isNotNull()) & (col("hourly_std_mw") > 0),
        (col("energy_mw") - col("hourly_expected_mw")) / col("hourly_std_mw")
    ).otherwise(0.0)
)

disruption_df = disruption_df.withColumn(
    "is_disruption",
    when(spark_abs(col("z_score")) > 2, 1).otherwise(0)
)

disruptions_only = disruption_df.filter(col("is_disruption") == 1)

display(disruptions_only.orderBy(col("z_score").desc()).limit(50))

total_rows = disruption_df.count()
total_disruptions = disruptions_only.count()
print(f"\nTotal intervals:    {total_rows}")
print(f"Total disruptions: {total_disruptions}")
print(f"Disruption rate:   {total_disruptions / total_rows * 100:.2f}%")

print("\n=== Disruptions by Fuel Type ===")
disruptions_only.groupBy("fuel_type") \
    .agg(count("*").alias("disruption_count")) \
    .orderBy(col("disruption_count").desc()) \
    .show()

# ═══════════════════════════════════════════════════════════════════
# STEP 5: Exploratory Analysis
#
# Examines disruption patterns by fuel type, hour of day, and day of
# week. Also computes Pearson correlations between energy output and
# each weather variable, per fuel type.
# ═══════════════════════════════════════════════════════════════════

print("=== Disruptions by Fuel Type ===")
disruption_counts = disruptions_only.groupBy("fuel_type").agg(
    count("*").alias("disruption_count")
).orderBy(col("disruption_count").desc())
display(disruption_counts)

print("\n=== Disruptions by Hour of Day ===")
hourly_disruptions = disruptions_only \
    .withColumn("hour_of_day", hour(col("timestamp"))) \
    .groupBy("hour_of_day") \
    .agg(count("*").alias("disruption_count")) \
    .orderBy("hour_of_day")
display(hourly_disruptions)

print("\n=== Disruptions by Day of Week (1=Sun, 7=Sat) ===")
dow_disruptions = (
    disruptions_only
    .withColumn("dow", dayofweek(col("timestamp")))
    .groupBy("dow")
    .agg(count("*").alias("disruption_count"))
    .orderBy("dow")
)
display(dow_disruptions)

print("\n=== Weather-Energy Correlations by Fuel Type ===")
fuel_types = [row.fuel_type for row in disruption_df.select("fuel_type").distinct().collect()]
corr_results = []
for ft in fuel_types:
    ft_df = disruption_df.filter(col("fuel_type") == ft)
    for wcol in ["temperature", "wind_speed", "solar_irradiance", "precipitation"]:
        c = ft_df.stat.corr("energy_mw", wcol)
        corr_results.append({
            "fuel_type": ft,
            "weather_var": wcol,
            "correlation": float(c) if c is not None else None
        })

corr_df = spark.createDataFrame(corr_results)
display(corr_df.orderBy(col("correlation").desc()))

# ═══════════════════════════════════════════════════════════════════
# STEP 6: Weather-Expected Regression Model
#
# Trains a Random Forest regressor to predict actual energy output from
# fuel type, hourly expected MW (climatology), and weather variables.
# Residuals (actual − predicted) summarize remaining error.
# They do NOT establish that the weather caused an anomaly.
# ═══════════════════════════════════════════════════════════════════

weather_feature_cols = ["temperature", "wind_speed", "wind_gust", "solar_irradiance",
                        "precipitation", "humidity", "cloud_cover"]

ml_df = disruption_df.select(
    "timestamp", "fuel_type",
    "hourly_expected_mw",
    "energy_mw",
    "is_disruption",
    "z_score",
    *weather_feature_cols
).na.drop()

print("=== Dataset Summary ===")
print(f"Total rows: {ml_df.count()}")
ml_df.describe("energy_mw", "hourly_expected_mw").show()

fuel_indexer = StringIndexer(inputCol="fuel_type", outputCol="fuel_type_idx")
assembler = VectorAssembler(
    inputCols=["fuel_type_idx", "hourly_expected_mw"] + weather_feature_cols,
    outputCol="features"
)
rf = RandomForestRegressor(
    featuresCol="features", labelCol="energy_mw",
    numTrees=50, maxDepth=8, seed=42
)
pipeline = Pipeline(stages=[fuel_indexer, assembler, rf])

train_df = ml_df.filter(col("timestamp") < to_timestamp(lit(TRAIN_CUTOFF)))
test_df = ml_df.filter(col("timestamp") >= to_timestamp(lit(TRAIN_CUTOFF)))
print(f"Train rows: {train_df.count()}, Test rows: {test_df.count()}")

print("Training weather-expected regression model...")
model = pipeline.fit(train_df)
predictions = model.transform(test_df)

evaluator_rmse = RegressionEvaluator(labelCol="energy_mw", predictionCol="prediction", metricName="rmse")
evaluator_r2   = RegressionEvaluator(labelCol="energy_mw", predictionCol="prediction", metricName="r2")
evaluator_mae  = RegressionEvaluator(labelCol="energy_mw", predictionCol="prediction", metricName="mae")

print(f"\n=== Model Performance ===")
reg_rmse = evaluator_rmse.evaluate(predictions)
reg_r2 = evaluator_r2.evaluate(predictions)
reg_mae = evaluator_mae.evaluate(predictions)
print(f"RMSE: {reg_rmse:.2f}")
print(f"R²:   {reg_r2:.4f}")
print(f"MAE:  {reg_mae:.2f}")

rf_model = model.stages[-1]
importances = rf_model.featureImportances.toArray()  # type: ignore
feature_names = ["fuel_type_idx", "hourly_expected_mw"] + weather_feature_cols
print("\n=== Feature Importances ===")
for name, imp in sorted(zip(feature_names, importances), key=lambda x: -x[1]):
    print(f"  {name:25s} {imp:.4f}")

residuals = predictions.withColumn("residual", col("energy_mw") - col("prediction"))
print("\n=== Residual Analysis ===")
residuals.describe("residual").show()

residual_std = residuals.agg({"residual": "stddev"}).collect()[0][0]
if residual_std and residual_std > 0:
    residuals = residuals.withColumn("residual_z", col("residual") / lit(residual_std))
else:
    residuals = residuals.withColumn("residual_z", lit(0.0))

disruption_residuals = residuals.filter(col("is_disruption") == 1)
explained = disruption_residuals.filter(spark_abs(col("residual_z")) <= 1).count()
unexplained = disruption_residuals.filter(spark_abs(col("residual_z")) > 1).count()
total_disr = disruption_residuals.count()

if total_disr > 0:
    print(f"\nOf {total_disr} disruptions (|z|>2):")
    print(f"  Anomalies with small regression residual (|z| ≤ 1): {explained} ({explained/total_disr*100:.1f}%)")
    print(f"  Anomalies with larger residual (|z| > 1):        {unexplained} ({unexplained/total_disr*100:.1f}%)")

print("\n=== Sample Predictions (largest negative residuals) ===")
residuals_display = residuals \
    .withColumn("predicted_mw", spark_round(col("prediction"))) \
    .withColumn("residual_mw", spark_round(col("residual")))
display(residuals_display.select(
    "fuel_type", "energy_mw", "predicted_mw", "residual_mw",
    "is_disruption",
    spark_round(col("z_score"), 2).alias("z_score"),
    spark_round(col("residual_z"), 2).alias("residual_z")
).orderBy(col("residual").asc()).limit(20))

# ═══════════════════════════════════════════════════════════════════
# STEP 7: Disruption Classification Model (with engineered features)
#
# Trains a weighted Random Forest classifier to predict whether a given
# hour/fuel-type combination will be a disruption. Class weights are
# inversely proportional to prevalence to handle the ~4% disruption rate.
# Engineered weather features capture temporal dynamics (rate of change,
# rolling averages) and interactions (temperature × wind chill effect).
# A custom probability threshold balances recall vs. precision.
# ═══════════════════════════════════════════════════════════════════

# ── Feature engineering: weather dynamics and interactions ───
# temp_delta_1h:       Rate of temperature change over 1 hour (cold front detection)
# temp_3h_avg:        3-hour rolling average temperature (sustained heat/cold)
# wind_3h_max:        3-hour rolling max wind speed (gust events)
# temp_extremity:     Distance from 15°C baseline (measures how extreme the temp is)
# temp_wind_interaction: Temperature × wind speed / 10 (wind chill proxy)
w = Window.partitionBy("fuel_type").orderBy(col("timestamp"))

clf_enhanced = disruption_df \
    .withColumn("temp_delta_1h", col("temperature") - spark_lag("temperature", 1).over(w)) \
    .withColumn("temp_3h_avg", avg("temperature").over(w.rowsBetween(-2, 0))) \
    .withColumn("wind_3h_max", spark_max("wind_speed").over(w.rowsBetween(-2, 0))) \
    .withColumn("temp_extremity", spark_abs(col("temperature") - 15)) \
    .withColumn("temp_wind_interaction", col("temperature") * col("wind_speed") / 10)

weather_feature_cols = ["temperature", "wind_speed", "wind_gust", "solar_irradiance",
                        "precipitation", "humidity", "cloud_cover",
                        "temp_delta_1h", "temp_3h_avg", "wind_3h_max",
                        "temp_extremity", "temp_wind_interaction"]

clf_df = clf_enhanced.select(
    "timestamp", "fuel_type", "hour_of_day", "hourly_expected_mw",
    "is_disruption", *weather_feature_cols
).na.drop()

# Chronological train/test split, not a random split.
train_clf = clf_df.filter(col("timestamp") < to_timestamp(lit(TRAIN_CUTOFF)))
test_clf = clf_df.filter(col("timestamp") >= to_timestamp(lit(TRAIN_CUTOFF)))

# Weights are computed ONLY from the training period, not from future labels.
total_count = train_clf.count()
disr_count = train_clf.filter(col("is_disruption") == 1).count()
non_disr_count = total_count - disr_count
if min(total_count, disr_count, non_disr_count) == 0:
    raise ValueError("One of the training classes is empty. Check dates and anomaly labels.")
weight_disr = total_count / (2.0 * disr_count)
weight_non  = total_count / (2.0 * non_disr_count)

print("=== Class Distribution ===")
print(f"Disruptions:     {disr_count} ({disr_count/total_count*100:.2f}%)")
print(f"Non-disruptions: {non_disr_count} ({non_disr_count/total_count*100:.2f}%)")
print(f"Class weights →  disruption: {weight_disr:.2f}  |  non-disruption: {weight_non:.2f}")

train_clf = train_clf.withColumn(
    "class_weight",
    when(col("is_disruption") == 1, lit(weight_disr)).otherwise(lit(weight_non))
)

fuel_indexer_clf = StringIndexer(inputCol="fuel_type", outputCol="fuel_type_idx")
clf_assembler = VectorAssembler(
    inputCols=["fuel_type_idx", "hour_of_day", "hourly_expected_mw"] + weather_feature_cols,
    outputCol="features"
)
rf_clf = RandomForestClassifier(
    featuresCol="features", labelCol="is_disruption", weightCol="class_weight",
    numTrees=200, maxDepth=8, seed=42
)
clf_pipeline = Pipeline(stages=[fuel_indexer_clf, clf_assembler, rf_clf])

print(f"\nTrain rows: {train_clf.count()}, Test rows: {test_clf.count()}")

print("Training weighted Random Forest classifier...")
clf_model = clf_pipeline.fit(train_clf)
clf_predictions = clf_model.transform(test_clf)

# Apply custom probability threshold (0.57).
# Lower values increase recall (catch more disruptions) but raise false alarms.
# Higher values reduce false positives but miss more real disruptions.
# Previous threshold 0.57 is a starting value only, not tuned on this holdout.
DISRUPTION_THRESHOLD = 0.57
clf_predictions = clf_predictions.withColumn("prob_arr", vector_to_array(col("probability")))
clf_predictions = clf_predictions.withColumn(
    "prediction",
    when(col("prob_arr").getItem(1) >= DISRUPTION_THRESHOLD, 1.0).otherwise(0.0)
)

evaluator_auc  = BinaryClassificationEvaluator(labelCol="is_disruption", rawPredictionCol="rawPrediction", metricName="areaUnderROC")
evaluator_acc  = MulticlassClassificationEvaluator(labelCol="is_disruption", predictionCol="prediction", metricName="accuracy")
evaluator_prec = MulticlassClassificationEvaluator(labelCol="is_disruption", predictionCol="prediction", metricName="weightedPrecision")
evaluator_rec  = MulticlassClassificationEvaluator(labelCol="is_disruption", predictionCol="prediction", metricName="weightedRecall")
evaluator_f1   = MulticlassClassificationEvaluator(labelCol="is_disruption", predictionCol="prediction", metricName="f1")

print(f"\n=== Classification Model Performance (threshold = {DISRUPTION_THRESHOLD}) ===")
clf_auc = evaluator_auc.evaluate(clf_predictions)
clf_acc = evaluator_acc.evaluate(clf_predictions)
clf_weighted_p = evaluator_prec.evaluate(clf_predictions)
clf_weighted_r = evaluator_rec.evaluate(clf_predictions)
clf_weighted_f1 = evaluator_f1.evaluate(clf_predictions)
print(f"AUC-ROC:            {clf_auc*100:.2f}%")
print(f"Accuracy:           {clf_acc*100:.2f}%")
print(f"Weighted Precision: {clf_weighted_p*100:.2f}%")
print(f"Weighted Recall:    {clf_weighted_r*100:.2f}%")
print(f"Weighted F1:        {clf_weighted_f1*100:.2f}%")

print(f"\n=== Confusion Matrix (threshold={DISRUPTION_THRESHOLD}, rows=actual, cols=predicted) ===")
clf_predictions.groupBy("is_disruption", "prediction").count() \
    .orderBy("is_disruption", "prediction") \
    .show()

rf_clf_model = clf_model.stages[-1]
clf_importances = rf_clf_model.featureImportances.toArray()  # type: ignore
clf_feature_names = ["fuel_type_idx", "hour_of_day", "hourly_expected_mw"] + weather_feature_cols
print("\n=== Feature Importances ===")
for name, imp in sorted(zip(clf_feature_names, clf_importances), key=lambda x: -x[1]):
    print(f"  {name:25s} {imp*100:.2f}%")

clf_pred = clf_predictions
clf_pred = clf_pred.withColumn("disruption_prob", format_string("%.2f%%", col("prob_arr").getItem(1) * 100))

print("\n=== Top 20 Predicted Disruptions (highest probability) ===")
display(clf_pred.select(
    "fuel_type", "hour_of_day", "hourly_expected_mw",
    "is_disruption", "prediction", "disruption_prob",
    "temperature", "wind_speed", "solar_irradiance"
).orderBy(col("prob_arr").getItem(1).desc()).limit(20))

print("\n=== Lowest 20 Predicted Non-Disruptions (lowest probability) ===")
display(clf_pred.select(
    "fuel_type", "hour_of_day", "hourly_expected_mw",
    "is_disruption", "prediction", "disruption_prob",
    "temperature", "wind_speed", "solar_irradiance"
).orderBy(col("prob_arr").getItem(1).asc()).limit(20))

t_models_ready = time.perf_counter()

# =====================================================================
# STEP 8: True positive-class validation and CSV output for Power BI.
# =====================================================================
print("\n=== ANOMALY CLASS VALIDATION ===")
cm_rows = clf_predictions.groupBy("is_disruption", "prediction").count().collect()
cm = {(int(r["is_disruption"]), int(r["prediction"])): r["count"] for r in cm_rows}
tn, fp = cm.get((0, 0), 0), cm.get((0, 1), 0)
fn, tp = cm.get((1, 0), 0), cm.get((1, 1), 0)
anomaly_precision = tp / (tp + fp) if (tp + fp) else 0.0
anomaly_recall = tp / (tp + fn) if (tp + fn) else 0.0
anomaly_f1 = 2 * tp / (2 * tp + fp + fn) if (2 * tp + fp + fn) else 0.0
always_normal_accuracy = (tn + fp) / (tn + fp + fn + tp) if cm else 0.0
print(f"True positives: {tp} | False positives: {fp}")
print(f"False negatives: {fn} | True negatives: {tn}")
print(f"ANOMALY precision: {anomaly_precision:.2%}")
print(f"ANOMALY recall:    {anomaly_recall:.2%}")
print(f"ANOMALY F1:        {anomaly_f1:.2%}")
print(f"Always-normal baseline accuracy: {always_normal_accuracy:.2%}")
print("NOTE: Anomalies are statistically unusual output, not verified grid outages.")
print("NOTE: Weather measurements for a given hour describe that hour, not a prior weather forecast.")

def export_csv(spark_df, filename, columns):
    """Write one ordinary CSV directly through Python (avoids Windows Hadoop output commit issues)."""
    path = EXPORT_DIR / filename
    print(f"Exporting {filename} ...")
    count_exported = 0
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(columns)
        for r in spark_df.select(*columns).toLocalIterator():
            writer.writerow([r[c] for c in columns])
            count_exported += 1
    print(f"  Saved {count_exported:,} rows at {path}")

cols_weather = ["timestamp", "fuel_type", "energy_mw", "temperature", "wind_speed",
                "wind_gust", "solar_irradiance", "precipitation", "humidity", "cloud_cover"]
export_csv(joined_df.orderBy("timestamp", "fuel_type"), "energy_weather_hourly.csv", cols_weather)

export_csv(predictions.orderBy("timestamp", "fuel_type"), "regression_predictions.csv",
           ["timestamp", "fuel_type", "energy_mw", "prediction", "temperature",
            "wind_speed", "solar_irradiance", "cloud_cover"])
export_csv(clf_predictions.orderBy("timestamp", "fuel_type"), "classification_predictions.csv",
           ["timestamp", "fuel_type", "is_disruption", "prediction", "hour_of_day",
            "temperature", "wind_speed", "solar_irradiance"])

with (EXPORT_DIR / "validation_metrics.csv").open("w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(["metric", "value", "notes"])
    for row in [
        ("train_end_exclusive", TRAIN_CUTOFF, "Training records have earlier timestamps"),
        ("regression_R2", reg_r2, "Oct-Dec holdout"),
        ("regression_RMSE", reg_rmse, "Units follow source spreadsheet"),
        ("regression_MAE", reg_mae, "Units follow source spreadsheet"),
        ("classification_AUC_ROC", clf_auc, "Oct-Dec holdout"),
        ("classification_accuracy", clf_acc, "Oct-Dec holdout"),
        ("anomaly_precision", anomaly_precision, "Positive class: statistical anomaly"),
        ("anomaly_recall", anomaly_recall, "Positive class: statistical anomaly"),
        ("anomaly_F1", anomaly_f1, "Positive class: statistical anomaly"),
        ("always_normal_accuracy", always_normal_accuracy, "Simple comparator"),
        ("true_positive", tp, "Oct-Dec holdout"),
        ("false_positive", fp, "Oct-Dec holdout"),
        ("false_negative", fn, "Oct-Dec holdout"),
        ("true_negative", tn, "Oct-Dec holdout"),
    ]:
        writer.writerow(row)

t_end = time.perf_counter()
with (EXPORT_DIR / "batch_benchmark.csv").open("w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(["stage", "elapsed_seconds", "notes"])
    writer.writerows([
        ("excel_ingestion", round(t_energy_ready - PROGRAM_STARTED, 2), "Includes reading Excel and Spark row count"),
        ("weather_retrieval", round(t_weather_ready - t_energy_ready, 2), "Includes external API calls"),
        ("weather_energy_join", round(t_join_ready - t_weather_ready, 2), "Spark join and quality checks"),
        ("analysis_and_training", round(t_models_ready - t_join_ready, 2), "Anomalies and both ML models"),
        ("csv_export", round(t_end - t_models_ready, 2), "Includes validation actions and exports"),
        ("end_to_end_batch", round(t_end - PROGRAM_STARTED, 2), "Includes API latency, not streaming latency"),
    ])
print(f"\nFiles saved in: {EXPORT_DIR}")
print("✓ Pipeline complete. Check the outputs folder.")
spark.stop()
