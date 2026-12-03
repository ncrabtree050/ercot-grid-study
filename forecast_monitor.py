"""
ERCOT Weather-Energy Disruption Pipeline

Correlates ERCOT 2025 hourly generation by fuel type with Texas weather
Detects disruptions via hourly climatology statistics
Trains weather-expected regression and disruption classification models
Runs a live 7-day forecast verified against posted ERCOT actuals
LIMITATION: ERCOT public API's formatting does not include fuel-type separation, can only verify Solar/Wind

Requirements:
    pip install pyspark pandas openpyxl requests
    put IntGenbyFuel2025.xlsx and .ercot.env next to this file
"""

import os
import csv
import time
import requests
import pandas as pd
from datetime import timedelta

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg, broadcast, col, count, date_format, date_trunc, dayofweek, hour,
    lit, stddev, to_timestamp, when,
    abs as spark_abs, round as spark_round, sum as spark_sum,
)

_SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
BUILTIN_SPARK = False
os.environ["PYSPARK_SUBMIT_ARGS"] = "--driver-memory 4g pyspark-shell"

spark = (
    SparkSession.builder
    .appName("ERCOT Weather-Energy Disruption Pipeline")
    .master("local[*]")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

def display(df, *args, **kwargs):
    try:
        df.show(truncate=False)
    except AttributeError:
        print(df)

# ------ Config ------

# ERCOT hourly generation by fuel
XLSX_PATH = os.path.join(_SCRIPT_DIR, "IntGenbyFuel2025.xlsx")
MONTH_SHEETS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun",
                "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

# Output directory
DATA_DIR = os.path.join(_SCRIPT_DIR, "ercot_pipeline_outputs")

# ERCOT Public API credentials
ERCOT_ENV_FILES = [
    os.path.join(_SCRIPT_DIR, ".ercot.env"),
    os.path.join(DATA_DIR, ".env"),
]

ERCOT_CLIENT_ID = "fec253ea-0d06-4272-a5e6-b478baeecd70"
ERCOT_TOKEN_EP = ("https://ercotb2c.b2clogin.com/ercotb2c.onmicrosoft.com/" "B2C_1_PUBAPI-ROPC-FLOW/oauth2/v2.0/token")
ERCOT_API_ROOT = "https://api.ercot.com/api/public-reports/"
ERCOT_REPORTS = {"Wind": "NP4-732-CD", "Solar": "NP4-737-CD"}

OUTAGE_Z_BAR = -1.0
OUTAGE_MIN_HOURS = 18

MOM_FUELS = ("Wind", "Solar")
MOM_LAG_HOURS = 24
MOM_WINDOW_HOURS = 72

DISRUPTION_THRESHOLD = 0.65   
ANOMALY_Z = 1.5               
VOLATILE_FUELS = ("Wind", "Solar")

HIGH_Z = 1.0                  
HIGH_SHARE = 0.005
WATCH_SHARE = 0.0025
VOLATILE_PROB = 0.50          
VOLATILE_Z = 0.5
VOLATILE_SHARE = 0.010

MONITOR_CYCLE_MINUTE = 57     
MONITOR_LOG_RETENTION_DAYS = 14   
MONITOR_MAX_CYCLES = 1        

# ------ ERCOT generation workbook ------

PROGRAM_STARTED = time.perf_counter()

def parse_interval_to_offset(interval_str):
    """Convert an interval end-time label (e.g. '0:15' or '0:15 (DST)') to the
    interval START as a timedelta (end time minus 15 minutes)."""
    s = str(interval_str).split("(")[0].strip()  # Strip (DST)/(STD) suffixes
    parts = s.split(":")
    h, m = int(parts[0]), int(parts[1])
    return timedelta(hours=h, minutes=m) - timedelta(minutes=15)

# Read all monthly sheets
all_dfs = []
for sheet in MONTH_SHEETS:
    print(f"  Reading sheet: {sheet}...")
    df = pd.read_excel(XLSX_PATH, sheet_name=sheet, engine="openpyxl")
    df["Date"] = pd.to_datetime(df["Date"])

    # Drop static and redundant columns
    df = df.drop(columns=["Settlement Type", "Total"])

    # Identify columns
    id_cols = ["Date", "Fuel"]
    interval_cols = [c for c in df.columns if c not in id_cols]

    df_long = df.melt(
        id_vars=id_cols, value_vars=interval_cols,
        var_name="interval_end", value_name="energy_mw"
    )
    
    # Timestamp formatting
    df_long["interval_offset"] = df_long["interval_end"].apply(parse_interval_to_offset)
    df_long["timestamp"] = df_long["Date"] + df_long["interval_offset"]
    df_long = df_long.rename(columns={"Fuel": "fuel_type"})
    df_long = df_long[["timestamp", "fuel_type", "energy_mw"]]
    all_dfs.append(df_long)

energy_pdf = pd.concat(all_dfs, ignore_index=True)
energy_pdf = energy_pdf.dropna(subset=["energy_mw"])

# Convert to Spark DataFrame
energy_df = spark.createDataFrame(energy_pdf)
energy_df = energy_df.withColumn("timestamp", to_timestamp(col("timestamp")))

display(energy_df.select(
    date_format(col("timestamp"), "MM-dd-yyyy HH:mm:ss").alias("timestamp"),
    "fuel_type",
    spark_round(col("energy_mw"), 3).alias("energy_mw"),
).limit(20))
print(f"\nTotal rows:        {energy_df.count()}")
print(f"Date range:        {energy_pdf['timestamp'].min().strftime('%m-%d-%Y %H:%M:%S')}  to  {energy_pdf['timestamp'].max().strftime('%m-%d-%Y %H:%M:%S')}")
print(f"Fuel types:        {sorted(energy_pdf['fuel_type'].unique().tolist())}")
energy_df.printSchema()
t_energy_ready = time.perf_counter()

# ------ Texas weather (Open-Meteo archive) ------

CITIES = [
    ("Houston",      29.76,  -95.37),
    ("Dallas",       32.78,  -96.80),
    ("San Antonio",  29.42,  -98.49),
    ("West Texas",   31.50, -101.50),
]
WEATHER_VARS = ("temperature_2m,wind_speed_10m,wind_gusts_10m,"
                "shortwave_radiation,precipitation,"
                "relative_humidity_2m,cloud_cover")

# Determine date range from energy data
min_ts = energy_df.agg({"timestamp": "min"}).collect()[0][0]
max_ts = energy_df.agg({"timestamp": "max"}).collect()[0][0]
start_date = str(min_ts)[:10]
end_date   = str(max_ts)[:10]
print(f"Fetching weather {start_date} to {end_date} for {len(CITIES)} Texas cities")

# Fetch historical weather data for cities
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

display(weather_df.select(
    "city_name", "latitude", "longitude",
    date_format(col("timestamp"), "MM-dd-yyyy HH:mm:ss").alias("timestamp"),
    spark_round(col("temperature"), 3).alias("temperature"),
    spark_round(col("wind_speed"), 3).alias("wind_speed"),
    spark_round(col("wind_gust"), 3).alias("wind_gust"),
    spark_round(col("solar_irradiance"), 3).alias("solar_irradiance"),
    spark_round(col("precipitation"), 3).alias("precipitation"),
    "humidity", "cloud_cover",
).limit(20))
print(f"\nTotal weather rows: {weather_df.count()}")
print(f"Cities:             {weather_pdf['city_name'].unique().tolist()}")
weather_df.printSchema()
t_weather_ready = time.perf_counter()

# ------ Hourly alignment and join ------

# Average weather across all four Texas cities
weather_avg = weather_df.groupBy("timestamp").agg(
    avg("temperature").alias("temperature"),
    avg("wind_speed").alias("wind_speed"),
    avg("wind_gust").alias("wind_gust"),
    avg("solar_irradiance").alias("solar_irradiance"),
    avg("precipitation").alias("precipitation"),
    avg("humidity").alias("humidity"),
    avg("cloud_cover").alias("cloud_cover"),
)

# Sum 15-min energy intervals into hourly totals
energy_hourly = (
    energy_df
    .withColumn("hour_ts", date_trunc("hour", col("timestamp")))
    .groupBy("hour_ts", "fuel_type")
    .agg(spark_sum("energy_mw").alias("energy_mw"))
    .withColumnRenamed("hour_ts", "timestamp")
)

# 1:1 join on hourly timestamp
joined_df = energy_hourly.join(
    weather_avg,
    energy_hourly["timestamp"] == weather_avg["timestamp"],
    "left"
).drop(weather_avg["timestamp"])

display(joined_df.select(
    date_format(col("timestamp"), "MM-dd-yyyy HH:mm:ss").alias("timestamp"),
    "fuel_type",
    spark_round(col("energy_mw"), 3).alias("energy_mw"),
    spark_round(col("temperature"), 3).alias("temperature"),
    spark_round(col("wind_speed"), 3).alias("wind_speed"),
    spark_round(col("wind_gust"), 3).alias("wind_gust"),
    spark_round(col("solar_irradiance"), 3).alias("solar_irradiance"),
    spark_round(col("precipitation"), 3).alias("precipitation"),
    spark_round(col("humidity"), 3).alias("humidity"),
    spark_round(col("cloud_cover"), 3).alias("cloud_cover"),
).limit(20))

joined_df = joined_df.cache()

print(f"\nTotal joined rows:    {joined_df.count()}")
null_weather = joined_df.filter(col("temperature").isNull()).count()
print(f"Rows with null weather: {null_weather}")
joined_df.printSchema()
t_join_ready = time.perf_counter()

# ------ Disruption scoring (hourly climatology) ------

# Expected energy per fuel type x hour of day
climatology = (
    joined_df
    .withColumn("hour_of_day", hour(col("timestamp")))
    .groupBy("fuel_type", "hour_of_day")
    .agg(
        avg("energy_mw").alias("hourly_expected_mw"),
        stddev("energy_mw").alias("hourly_std_mw")
    )
).cache()  

# Join climatology baseline back to detail rows
disruption_base = joined_df.withColumn("hour_of_day", hour(col("timestamp")))

disruption_df = disruption_base.join(
    climatology, ["fuel_type", "hour_of_day"], "left"
)

# Calcs the z-score
disruption_df = disruption_df.withColumn(
    "z_score",
    when(
        (col("hourly_std_mw").isNotNull()) & (col("hourly_std_mw") > 0),
        (col("energy_mw") - col("hourly_expected_mw")) / col("hourly_std_mw")
    ).otherwise(0.0)
)

# Flags anomalies
disruption_df = disruption_df.withColumn(
    "is_disruption",
    when(spark_abs(col("z_score")) > 2, 1).otherwise(0)
)

disruptions_only = disruption_df.filter(col("is_disruption") == 1)

# Show top disruptions by z-score
display(disruptions_only.select(
    date_format(col("timestamp"), "MM-dd-yyyy HH:mm:ss").alias("timestamp"),
    "fuel_type", "hour_of_day",
    spark_round(col("energy_mw"), 3).alias("energy_mw"),
    spark_round(col("temperature"), 3).alias("temperature"),
    spark_round(col("wind_speed"), 3).alias("wind_speed"),
    spark_round(col("wind_gust"), 3).alias("wind_gust"),
    spark_round(col("solar_irradiance"), 3).alias("solar_irradiance"),
    spark_round(col("precipitation"), 3).alias("precipitation"),
    spark_round(col("humidity"), 3).alias("humidity"),
    spark_round(col("cloud_cover"), 3).alias("cloud_cover"),
    spark_round(col("hourly_expected_mw"), 3).alias("hourly_expected_mw"),
    spark_round(col("hourly_std_mw"), 3).alias("hourly_std_mw"),
    spark_round(col("z_score"), 3).alias("z_score"),
    "is_disruption",
).orderBy(col("z_score").desc()).limit(50))

total_rows = disruption_df.count()
total_disruptions = disruptions_only.count()
print(f"\nTotal intervals:    {total_rows}")
print(f"Total disruptions: {total_disruptions}")
print(f"Disruption rate:   {total_disruptions / total_rows * 100:.2f}%")

# Disruption counts by fuel
print("\n=== Disruptions by Fuel Type ===")
disruptions_only.groupBy("fuel_type") \
    .agg(count("*").alias("disruption_count")) \
    .orderBy(col("disruption_count").desc()) \
    .show()

# ------ Outage labeling and momentum features ------

from pyspark.sql.window import Window
from pyspark.sql.functions import lag as mom_lag

w_mom = Window.partitionBy("fuel_type").orderBy(col("timestamp"))
model_df = (disruption_df.withColumn("mom_24h_raw", mom_lag("z_score", MOM_LAG_HOURS).over(w_mom))
    .withColumn("mom_mean72_raw", avg("z_score").over(w_mom.rowsBetween(-MOM_WINDOW_HOURS, -1))))
model_df = (model_df.withColumn("mom_24h",
                when(col("fuel_type").isin(*MOM_FUELS), col("mom_24h_raw")).otherwise(lit(0.0)))
    .withColumn("mom_mean72",
                when(col("fuel_type").isin(*MOM_FUELS), col("mom_mean72_raw")).otherwise(lit(0.0)))
    .na.fill({"mom_24h": 0.0, "mom_mean72": 0.0})
    .drop("mom_24h_raw", "mom_mean72_raw"))

# Outage flag
out_pdf = model_df.select("timestamp", "fuel_type", "z_score").toPandas()
out_pdf = out_pdf.sort_values(["fuel_type", "timestamp"]).reset_index(drop=True)
out_pdf["sf"] = out_pdf["z_score"] <= OUTAGE_Z_BAR
_ps = out_pdf.groupby("fuel_type")["sf"].shift(1) == True
_pt = out_pdf.groupby("fuel_type")["timestamp"].shift(1)
_adj = (out_pdf["timestamp"] - _pt) == pd.Timedelta(hours=1)
out_pdf["new_run"] = out_pdf["sf"] & ~(_ps & _adj)
out_pdf["run"] = out_pdf["new_run"].cumsum()
out_pdf["run_len"] = 0
out_pdf.loc[out_pdf["sf"], "run_len"] = (out_pdf[out_pdf["sf"]].groupby("run")["sf"].transform("size"))
out_pdf["outage"] = (out_pdf["sf"] & (out_pdf["run_len"] >= OUTAGE_MIN_HOURS)).astype(int)
model_df = model_df.join(
    spark.createDataFrame(out_pdf[["timestamp", "fuel_type", "outage"]]),
    ["timestamp", "fuel_type"]).cache()

n_outage = int(out_pdf["outage"].sum())
print(f"Outage-rule hours (z <= {OUTAGE_Z_BAR} sustained >= {OUTAGE_MIN_HOURS}h): {n_outage}")
print("\nOutage hours by fuel:")
print(out_pdf[out_pdf["outage"] == 1].groupby("fuel_type").size().sort_values(ascending=False).to_string())
n_total_rows = model_df.count()
n_train = model_df.filter(col("outage") == 0).count()
print(f"\nModel training rows after outage exclusion: {n_train} "
      f"({n_train / n_total_rows * 100:.1f}% of {n_total_rows})")

# ------ Exploratory analysis ------

# Disruption count
print("=== Disruptions by Fuel Type ===")
disruption_counts = disruptions_only.groupBy("fuel_type").agg(
    count("*").alias("disruption_count")
).orderBy(col("disruption_count").desc())
display(disruption_counts)

# Disruption frequency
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

# Weather-energy correlations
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
display(corr_df.withColumn("correlation", spark_round(col("correlation"), 3))
        .orderBy(col("correlation").desc()))

# ------ Weather-expected regression ------

from pyspark.ml import Pipeline
from pyspark.ml.regression import RandomForestRegressor
from pyspark.ml.feature import VectorAssembler, StringIndexer
from pyspark.ml.evaluation import RegressionEvaluator

# --- Formatting the model and output DataFrames ---
weather_feature_cols = ["temperature", "wind_speed", "wind_gust", "solar_irradiance","precipitation", "humidity", "cloud_cover"]

ml_df = (model_df.select(
    "timestamp", "fuel_type",
    "hourly_expected_mw",
    "energy_mw",
    "is_disruption",
    "z_score",
    "outage",
    "mom_24h", "mom_mean72",
    *weather_feature_cols
).filter(col("outage") == 0).na.drop())

print("=== Dataset Summary ===")
print(f"Total rows: {ml_df.count()}")
ml_df.describe("energy_mw", "hourly_expected_mw").show()

fuel_indexer = StringIndexer(inputCol="fuel_type", outputCol="fuel_type_idx")

assembler = VectorAssembler(
    inputCols=(["fuel_type_idx", "hourly_expected_mw"] + weather_feature_cols
               + ["mom_24h", "mom_mean72"]),
    outputCol="features"
)

rf = RandomForestRegressor(
    featuresCol="features",
    labelCol="energy_mw",
    numTrees=50,
    maxDepth=8,
    seed=42
)

pipeline = Pipeline(stages=[fuel_indexer, assembler, rf])

print("Training weather-expected regression model...")
reg_model = pipeline.fit(ml_df)

# In-sample predictions over the full year
predictions = reg_model.transform(ml_df)

evaluator_rmse = RegressionEvaluator(labelCol="energy_mw", predictionCol="prediction", metricName="rmse")
evaluator_r2   = RegressionEvaluator(labelCol="energy_mw", predictionCol="prediction", metricName="r2")
evaluator_mae  = RegressionEvaluator(labelCol="energy_mw", predictionCol="prediction", metricName="mae")

print(f"\n=== Model Performance (in-sample, full year) ===")
reg_rmse = evaluator_rmse.evaluate(predictions)
reg_r2 = evaluator_r2.evaluate(predictions)
reg_mae = evaluator_mae.evaluate(predictions)
print(f"RMSE: {reg_rmse:.2f}")
print(f"R2:   {reg_r2:.3f}")
print(f"MAE:  {reg_mae:.2f}")

# Feature importances
rf_model = reg_model.stages[-1]
importances = rf_model.featureImportances.toArray()  # type: ignore
feature_names = (["fuel_type_idx", "hourly_expected_mw"] + weather_feature_cols + ["mom_24h", "mom_mean72"])
print("\n=== Feature Importances ===")
for name, imp in sorted(zip(feature_names, importances), key=lambda x: -x[1]):
    print(f"  {name:25s} {imp:.3f}")

# Residual analysis
residuals = predictions.withColumn(
    "residual", col("energy_mw") - col("prediction")
)

print("\n=== Residual Analysis ===")
residuals.describe("residual").show()

# Explainable vs Unexplainable Disruptions
residual_std = residuals.agg({"residual": "stddev"}).collect()[0][0]
if residual_std and residual_std > 0:
    residuals = residuals.withColumn(
        "residual_z", col("residual") / lit(residual_std)
    )
else:
    residuals = residuals.withColumn("residual_z", lit(0.0))

disruption_residuals = residuals.filter(col("is_disruption") == 1)
explained = disruption_residuals.filter(spark_abs(col("residual_z")) <= 1).count()
unexplained = disruption_residuals.filter(spark_abs(col("residual_z")) > 1).count()
total_disr = disruption_residuals.count()

if total_disr > 0:
    print(f"\nOf {total_disr} disruptions (|z|>2):")
    print(f"  Explained by weather (|residual z| <= 1): {explained} ({explained/total_disr*100:.1f}%)")
    print(f"  Unexplained (|residual z| > 1):         {unexplained} ({unexplained/total_disr*100:.1f}%)")

# Sample predictions
print("\n=== Sample Predictions (largest negative residuals) ===")
residuals_display = residuals \
    .withColumn("predicted_mw", spark_round(col("prediction"))) \
    .withColumn("residual_mw", spark_round(col("residual")))
display(residuals_display.select(
    "fuel_type",
    spark_round(col("energy_mw"), 3).alias("energy_mw"),
    "predicted_mw",
    "residual_mw",
    "is_disruption",
    spark_round(col("z_score"), 3).alias("z_score"),
    spark_round(col("residual_z"), 3).alias("residual_z")
).orderBy(col("residual").asc()).limit(20))

# ------ Disruption classifier ------

from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql.functions import format_string
from pyspark.sql.window import Window
from pyspark.sql.functions import lag as spark_lag, max as spark_max

w = Window.partitionBy("fuel_type").orderBy(col("timestamp"))

clf_enhanced = model_df \
    .withColumn("temp_delta_1h", col("temperature") - spark_lag("temperature", 1).over(w)) \
    .withColumn("temp_3h_avg", avg("temperature").over(w.rowsBetween(-2, 0))) \
    .withColumn("wind_3h_max", spark_max("wind_speed").over(w.rowsBetween(-2, 0))) \
    .withColumn("temp_extremity", spark_abs(col("temperature") - 15)) \
    .withColumn("temp_wind_interaction", col("temperature") * col("wind_speed") / 10)

weather_feature_cols = ["temperature", "wind_speed", "wind_gust", "solar_irradiance", "precipitation", "humidity", "cloud_cover",
                        "temp_delta_1h", "temp_3h_avg", "wind_3h_max", "temp_extremity", "temp_wind_interaction"]

# Fuel-conditional labeling
clf_enhanced = clf_enhanced.withColumn(
    "anomaly_label",
    when(col("fuel_type").isin(*VOLATILE_FUELS),
         (spark_abs(col("z_score")) >= ANOMALY_Z).cast("int"))
    .otherwise(col("is_disruption")))

clf_df = clf_enhanced.select(
    "timestamp", "fuel_type", "hour_of_day", "hourly_expected_mw",
    "anomaly_label", "outage", "mom_24h", "mom_mean72",
    *weather_feature_cols
).na.drop()

# Train on outage-excluded rows
train_clf = clf_df.filter(col("outage") == 0)

# Inverse-frequency class weights from the training data
total_count = train_clf.count()
disr_count = train_clf.filter(col("anomaly_label") == 1).count()
non_disr_count = total_count - disr_count

weight_disr = total_count / (2.0 * disr_count)
weight_non  = total_count / (2.0 * non_disr_count)

print("=== Class Distribution ===")
print(f"Disruptions:     {disr_count} ({disr_count/total_count*100:.2f}%)")
print(f"Non-disruptions: {non_disr_count} ({non_disr_count/total_count*100:.2f}%)")
print(f"Class weights - disruption: {weight_disr:.2f} | non-disruption: {weight_non:.2f}")

train_clf = train_clf.withColumn(
    "class_weight",
    when(col("anomaly_label") == 1, lit(weight_disr))
    .otherwise(lit(weight_non))
)

# Build classification pipeline
fuel_indexer_clf = StringIndexer(inputCol="fuel_type", outputCol="fuel_type_idx")

clf_assembler = VectorAssembler(
    inputCols=(["fuel_type_idx", "hour_of_day", "hourly_expected_mw"] + weather_feature_cols
               + ["mom_24h", "mom_mean72"]),
    outputCol="features"
)

rf_clf = RandomForestClassifier(
    featuresCol="features",
    labelCol="anomaly_label",
    weightCol="class_weight",
    numTrees=200,
    maxDepth=8,
    seed=42
)

clf_pipeline = Pipeline(stages=[fuel_indexer_clf, clf_assembler, rf_clf])

print(f"\nTraining rows: {train_clf.count()}")

# Train
print("Training weighted Random Forest classifier (outage-cleaned, with momentum)...")
clf_model = clf_pipeline.fit(train_clf)

# In-sample predictions over the full year
clf_predictions = clf_model.transform(clf_df)

# Class flag
clf_predictions = clf_predictions.withColumn("prob_arr", vector_to_array(col("probability")))
clf_predictions = clf_predictions.withColumn(
    "prediction",
    when(col("prob_arr").getItem(1) >= DISRUPTION_THRESHOLD, 1.0).otherwise(0.0)
)

evaluator_auc  = BinaryClassificationEvaluator(labelCol="anomaly_label", rawPredictionCol="rawPrediction", metricName="areaUnderROC")
evaluator_acc  = MulticlassClassificationEvaluator(labelCol="anomaly_label", predictionCol="prediction", metricName="accuracy")
evaluator_prec = MulticlassClassificationEvaluator(labelCol="anomaly_label", predictionCol="prediction", metricName="weightedPrecision")
evaluator_rec  = MulticlassClassificationEvaluator(labelCol="anomaly_label", predictionCol="prediction", metricName="weightedRecall")
evaluator_f1   = MulticlassClassificationEvaluator(labelCol="anomaly_label", predictionCol="prediction", metricName="f1")

print(f"\n=== Classification Model Performance (in-sample, full year, threshold = {DISRUPTION_THRESHOLD}) ===")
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

# Confusion matrix
print(f"\n=== Confusion Matrix (threshold={DISRUPTION_THRESHOLD}, rows=actual, cols=predicted) ===")
clf_predictions.groupBy("anomaly_label", "prediction").count() \
    .orderBy("anomaly_label", "prediction") \
    .show()

# Feature importances
rf_clf_model = clf_model.stages[-1]
clf_importances = rf_clf_model.featureImportances.toArray()  # type: ignore
clf_feature_names = (["fuel_type_idx", "hour_of_day", "hourly_expected_mw"] + weather_feature_cols + ["mom_24h", "mom_mean72"])
print("\n=== Feature Importances ===")
for name, imp in sorted(zip(clf_feature_names, clf_importances), key=lambda x: -x[1]):
    print(f"  {name:25s} {imp*100:.2f}%")

# Sample predictions with disruption probability
clf_pred = clf_predictions
clf_pred = clf_pred.withColumn("disruption_prob", format_string("%.2f%%", col("prob_arr").getItem(1) * 100))

print("\n=== Predicted Disruptions (in-sample, highest probability) ===")
display(clf_pred.select(
    "fuel_type",
    "hour_of_day",
    spark_round(col("hourly_expected_mw"), 3).alias("hourly_expected_mw"),
    "anomaly_label",
    "prediction",
    "disruption_prob",
    spark_round(col("temperature"), 3).alias("temperature"),
    spark_round(col("wind_speed"), 3).alias("wind_speed"),
    spark_round(col("solar_irradiance"), 3).alias("solar_irradiance")
).orderBy(col("prob_arr").getItem(1).desc()).limit(20))

print("\n=== Predicted Non-Disruptions (in-sample, lowest probability) ===")
display(clf_pred.select(
    "fuel_type",
    "hour_of_day",
    spark_round(col("hourly_expected_mw"), 3).alias("hourly_expected_mw"),
    "anomaly_label",
    "prediction",
    "disruption_prob",
    spark_round(col("temperature"), 3).alias("temperature"),
    spark_round(col("wind_speed"), 3).alias("wind_speed"),
    spark_round(col("solar_irradiance"), 3).alias("solar_irradiance")
).orderBy(col("prob_arr").getItem(1).asc()).limit(20))

t_models_ready = time.perf_counter()

# Anomaly class validation
print("\n=== ANOMALY CLASS VALIDATION ===")
cm_rows = clf_predictions.groupBy("anomaly_label", "prediction").count().collect()
cm = {(int(r["anomaly_label"]), int(r["prediction"])): r["count"] for r in cm_rows}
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

# ------ CSV exports ------

# Managed output location exists only alongside a built-in session
if BUILTIN_SPARK:
    spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.ercot_pipeline_outputs")

# Check for output folder, creates one if needed
os.makedirs(DATA_DIR, exist_ok=True)

def export_csv(spark_df, filename, columns):
    """Write a single CSV file to the output directory."""
    path = f"{DATA_DIR}/{filename}"
    print(f"Exporting {filename} ...")
    count_exported = 0
    with open(path, "w", newline="", encoding="utf-8") as file:
        writer = csv.writer(file)
        writer.writerow(columns)
        for r in spark_df.select(*columns).toLocalIterator():
            writer.writerow([r[c] for c in columns])
            count_exported += 1
    print(f"  Saved {count_exported:,} rows at {path}")

# energy_weather_hourly.csv
cols_weather = ["timestamp", "fuel_type", "energy_mw", "temperature", "wind_speed",
                "wind_gust", "solar_irradiance", "precipitation", "humidity", "cloud_cover"]
export_csv(joined_df.orderBy("timestamp", "fuel_type"), "energy_weather_hourly.csv", cols_weather)

# regression_predictions.csv
export_csv(predictions.orderBy("timestamp", "fuel_type"), "regression_predictions.csv",
           ["timestamp", "fuel_type", "energy_mw", "prediction", "temperature",
            "wind_speed", "solar_irradiance", "cloud_cover"])

# classification_predictions.csv
export_csv(clf_predictions.orderBy("timestamp", "fuel_type"), "classification_predictions.csv",
          ["timestamp", "fuel_type", "anomaly_label", "prediction", "hour_of_day",
           "temperature", "wind_speed", "solar_irradiance"])

# validation_metrics.csv
with open(f"{DATA_DIR}/validation_metrics.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(["metric", "value", "notes"])
    for row in [
        ("evaluation_scope", "in_sample_full_year", "Model trained and scored on the same full-year data"),
        ("regression_R2", reg_r2, "In-sample, full year"),
        ("regression_RMSE", reg_rmse, "Units follow source spreadsheet"),
        ("regression_MAE", reg_mae, "Units follow source spreadsheet"),
        ("classification_AUC_ROC", clf_auc, "In-sample, full year"),
        ("classification_accuracy", clf_acc, "In-sample, full year"),
        ("anomaly_precision", anomaly_precision, "Positive class: statistical anomaly"),
        ("anomaly_recall", anomaly_recall, "Positive class: statistical anomaly"),
        ("anomaly_F1", anomaly_f1, "Positive class: statistical anomaly"),
        ("always_normal_accuracy", always_normal_accuracy, "Simple comparator"),
        ("true_positive", tp, "In-sample, full year"),
        ("false_positive", fp, "In-sample, full year"),
        ("false_negative", fn, "In-sample, full year"),
        ("true_negative", tn, "In-sample, full year"),
    ]:
        writer.writerow(row)
print(f"  Saved validation_metrics.csv at {DATA_DIR}/validation_metrics.csv")

# batch_benchmark.csv
t_end = time.perf_counter()
with open(f"{DATA_DIR}/batch_benchmark.csv", "w", newline="", encoding="utf-8") as f:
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
print(f"  Saved batch_benchmark.csv at {DATA_DIR}/batch_benchmark.csv")

print(f"\nAll files saved in: {DATA_DIR}")

# ------ Live 7-day forecast ------

# Fetch the Open-Meteo forecast 
# Severity - Statistical extremes vs Actual operational impact

from pyspark.sql.window import Window as SparkWindow
from pyspark.sql.functions import (
    lag as spark_lag2, max as spark_max2, min as spark_min, format_string,
    abs as spark_abs, count
)
from pyspark.ml.functions import vector_to_array as v2a

FORECAST_DAYS = 7   # Open-Meteo forecast horizon

# Timezone shenanigans
now_chicago = pd.Timestamp.now(tz="America/Chicago").tz_localize(None).floor("h")
print(f"Live run at (Chicago): {now_chicago.strftime('%m-%d-%Y %H:%M:%S')}")

# Fetch the live forecast for each city
fc_pdfs = []
for city_name, lat, lon in CITIES:
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": lat, "longitude": lon,
        "hourly": WEATHER_VARS,
        "timezone": "America/Chicago",
        "forecast_days": FORECAST_DAYS,
    }
    resp = requests.get(url, params=params, timeout=120)
    resp.raise_for_status()
    hourly = resp.json()["hourly"]
    fc_pdfs.append(pd.DataFrame({
        "city_name": city_name,
        "timestamp": hourly["time"],
        "temperature": hourly["temperature_2m"],
        "wind_speed": hourly["wind_speed_10m"],
        "wind_gust": hourly["wind_gusts_10m"],
        "solar_irradiance": hourly["shortwave_radiation"],
        "precipitation": hourly["precipitation"],
        "humidity": hourly["relative_humidity_2m"],
        "cloud_cover": hourly["cloud_cover"],
    }))
    print(f"  Fetched forecast: {city_name} ({hourly['time'][0]} to {hourly['time'][-1]})")

fc_weather_df = spark.createDataFrame(pd.concat(fc_pdfs, ignore_index=True))
fc_weather_df = fc_weather_df.withColumn("timestamp", to_timestamp(col("timestamp")))

# Average across the 4 cities
fc_avg = fc_weather_df.groupBy("timestamp").agg(
    avg("temperature").alias("temperature"),
    avg("wind_speed").alias("wind_speed"),
    avg("wind_gust").alias("wind_gust"),
    avg("solar_irradiance").alias("solar_irradiance"),
    avg("precipitation").alias("precipitation"),
    avg("humidity").alias("humidity"),
    avg("cloud_cover").alias("cloud_cover"),
)

fc_start = fc_avg.agg(spark_min("timestamp")).collect()[0][0]
hist_tail = weather_avg.filter(
    (col("timestamp") >= fc_start - timedelta(hours=3)) & (col("timestamp") < fc_start)
)
wx = hist_tail.unionByName(fc_avg)

# Engineered features over the combined series
w_weather = SparkWindow.partitionBy(lit(1)).orderBy(col("timestamp"))
wx_feat = wx \
    .withColumn("temp_delta_1h", col("temperature") - spark_lag2("temperature", 1).over(w_weather)) \
    .withColumn("temp_3h_avg", avg("temperature").over(w_weather.rowsBetween(-2, 0))) \
    .withColumn("wind_3h_max", spark_max2("wind_speed").over(w_weather.rowsBetween(-2, 0))) \
    .withColumn("temp_extremity", spark_abs(col("temperature") - 15)) \
    .withColumn("temp_wind_interaction", col("temperature") * col("wind_speed") / 10)

# One prediction row per future hour x fuel type
fuel_baselines = climatology.select("fuel_type", "hour_of_day", "hourly_expected_mw", "hourly_std_mw")
live_rows = (
    wx_feat
    .filter(col("timestamp") >= to_timestamp(lit(str(now_chicago))))
    .withColumn("hour_of_day", hour(col("timestamp")))
    .join(fuel_baselines, "hour_of_day")
    .withColumn("sys_expected_mw",
                spark_sum("hourly_expected_mw").over(SparkWindow.partitionBy("timestamp")))
    .na.drop()
)
print(f"\nPrediction rows (future hours x fuel types): {live_rows.count()}")

# ------ Momentum features (Wind/Solar only) ------
# ERCOT why is your formatting inconsistent between years

import io as _io_mom
import zipfile as _zip_mom


def _ercot_wind_solar_actuals():
    """Latest NP4 wind/solar hourly actuals: (timestamp, fuel_type, actual_mw)."""
    creds = {"key": None, "username": None, "password": None}
    mapping = {"ERCOT_API_KEY": "key", "ERCOT_USERNAME": "username",
               "ERCOT_PASSWORD": "password"}
    
    for path in ERCOT_ENV_FILES:
        try:
            with open(path, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith("#") or "=" not in line: continue
                    k, v = line.split("=", 1)
                    field = mapping.get(k.strip())
                    if field and not creds[field]: creds[field] = v
        except FileNotFoundError: continue

    missing = [k for k, v in creds.items() if not v]
    if missing:
        raise ValueError(f"Missing ERCOT credentials {missing} (momentum features)")
    body = {"grant_type": "password", "client_id": ERCOT_CLIENT_ID,
            "username": creds["username"], "password": creds["password"],
            "scope": f"openid {ERCOT_CLIENT_ID} offline_access",
            "response_type": "id_token"}
    resp = requests.post(ERCOT_TOKEN_EP, data=body,
                         headers={"Content-Type": "application/x-www-form-urlencoded"}, timeout=60)
    resp.raise_for_status()
    headers = {"User-Agent": "Mozilla/5.0",
               "Authorization": f"Bearer {resp.json()['access_token']}",
               "Ocp-Apim-Subscription-Key": creds["key"]}
    frames = []

    for fuel, emil in ERCOT_REPORTS.items():
        listing = requests.get(f"{ERCOT_API_ROOT}archive/{emil}", headers=headers, params={"size": 1}, timeout=60)
        listing.raise_for_status()
        arts = listing.json().get("archives", [])
        if not arts:
            print(f"  {fuel}: no archive file posted")
            continue
        dl = requests.get(arts[0]["_links"]["endpoint"]["href"], headers=headers, timeout=120)
        dl.raise_for_status()
        zf = _zip_mom.ZipFile(_io_mom.BytesIO(dl.content))
        csv_name = next(n for n in zf.namelist() if n.lower().endswith(".csv"))
        with zf.open(csv_name) as f:
            pdf = pd.read_csv(f)
        ts = pd.to_datetime(pdf["DELIVERY_DATE"]) + pd.to_timedelta(
            pdf["HOUR_ENDING"].astype(int) - 1, unit="h")
        frames.append(pd.DataFrame({"timestamp": ts, "fuel_type": fuel, "actual_mw": pdf["SYSTEM_WIDE_GEN"].astype(float)}))
        print(f"  {fuel}: actuals {ts.min()} to {ts.max()}")
    return pd.concat(frames, ignore_index=True)


print("Fetching ERCOT wind/solar actuals for momentum features...")
mom_actuals = _ercot_wind_solar_actuals()
clim_ws_pdf = (climatology.filter(col("fuel_type").isin(*MOM_FUELS))
               .select("fuel_type", "hour_of_day", "hourly_expected_mw", "hourly_std_mw").toPandas())
momz = mom_actuals.copy()
momz["hour_of_day"] = momz["timestamp"].dt.hour
momz = momz.merge(clim_ws_pdf, on=["fuel_type", "hour_of_day"], how="left")
momz["en_z"] = (momz["actual_mw"] - momz["hourly_expected_mw"]) / momz["hourly_std_mw"]
momz = momz.dropna(subset=["en_z"]).sort_values("timestamp")
mom_series = {f: g.set_index("timestamp")["en_z"] for f, g in momz.groupby("fuel_type")}
fc_timestamps = live_rows.select("timestamp").distinct().toPandas()["timestamp"]
mom_rows = []
for fuel in MOM_FUELS:
    s = mom_series.get(fuel)
    if s is None or s.empty:
        continue
    last_hour = s.index.max()
    for t in fc_timestamps:
        lag = t - timedelta(hours=MOM_LAG_HOURS)
        mom24 = float(s.loc[lag]) if lag in s.index else float(s.iloc[-1])
        end = min(t - timedelta(hours=1), last_hour)
        window = s.loc[(s.index > end - timedelta(hours=MOM_WINDOW_HOURS)) & (s.index <= end)]
        mom_rows.append({"timestamp": t, "fuel_type": fuel, "mom_24h": mom24, "mom_mean72": float(window.mean()) if len(window) else 0.0})
mom_df = spark.createDataFrame(pd.DataFrame(mom_rows))

live_rows = (live_rows.join(broadcast(mom_df), ["timestamp", "fuel_type"], "left")
             .na.fill({"mom_24h": 0.0, "mom_mean72": 0.0}))
print(f"Momentum features attached for {len(mom_rows)} Wind/Solar forecast rows")

# Score with the trained classifier
live_pred = clf_model.transform(live_rows)
live_pred = live_pred.withColumn("prob_arr", v2a(col("probability")))
live_pred = live_pred.withColumn(
    "will_disrupt", when(col("prob_arr").getItem(1) >= DISRUPTION_THRESHOLD, 1).otherwise(0)
)

# Score with the trained regression
live_pred = reg_model.transform(
    live_pred.drop("fuel_type_idx", "features", "prediction", "rawPrediction", "probability")
).withColumn("predicted_mw", spark_round(col("prediction"), 0)).drop("prediction")

# No-signal hours - prevents downtime hours from causing problems in the statistics and output
live_pred = live_pred.withColumn(
    "predicted_mw",
    when(col("hourly_std_mw") < 5.0, col("hourly_expected_mw")).otherwise(col("predicted_mw"))
)

# Magnitude gate 
live_pred = live_pred.withColumn(
    "predicted_z",
    spark_round((col("predicted_mw") - col("hourly_expected_mw")) / col("hourly_std_mw"), 2)
)

# Materiality - predicted deviation as a share of that hour's expected system generation
live_pred = live_pred.withColumn(
    "dev_share",
    spark_abs(col("predicted_mw") - col("hourly_expected_mw")) / col("sys_expected_mw")
)

live_pred = live_pred.withColumn(
    "direction",
    when(col("predicted_mw") < col("hourly_expected_mw"), "shortfall").otherwise("surplus")
)

_vol = col("fuel_type").isin(*VOLATILE_FUELS)
_p1 = col("prob_arr").getItem(1)
live_pred = live_pred.withColumn(
    "severity",
    when((_vol & (_p1 >= VOLATILE_PROB) & (spark_abs(col("predicted_z")) >= HIGH_Z)
               & (col("dev_share") >= VOLATILE_SHARE))
          | ((~_vol) & (col("will_disrupt") == 1) & (spark_abs(col("predicted_z")) >= HIGH_Z)
             & (col("dev_share") >= HIGH_SHARE)), "High")
    .when((_vol & (_p1 >= VOLATILE_PROB) & (spark_abs(col("predicted_z")) >= VOLATILE_Z)
               & (col("dev_share") >= VOLATILE_SHARE))
          | ((~_vol) & (col("will_disrupt") == 1) & (spark_abs(col("predicted_z")) >= 0.4)
             & (col("dev_share") >= WATCH_SHARE)), "Watch")
    .when((col("will_disrupt") == 1) | (_vol & (_p1 >= VOLATILE_PROB)), "Dropped")
    .otherwise("None")
)

# Summary output
n_total = live_pred.count()
n_high = live_pred.filter(col("severity") == "High").count()
n_watch = live_pred.filter(col("severity") == "Watch").count()
n_dropped = live_pred.filter(col("severity") == "Dropped").count()
print(f"\nPrediction rows: {n_total}")
print(f"High:    {n_high}  (Wind/Solar: prob >= 0.50, |z| >= 1, >= 1% of grid; others: flagged, |z| >= 1, >= 0.5%)")
print(f"Watch:   {n_watch}  (Wind/Solar: prob >= 0.50, |z| >= 0.5, >= 1% of grid; others: flagged, |z| >= 0.4, >= 0.25%)")
print(f"Dropped: {n_dropped}  (flagged but |predicted z| < 0.4 - at baseline, magnitude artifact)")
print("\n=== High / Watch by Fuel Type ===")
live_pred.filter(col("severity").isin("High", "Watch")) \
    .groupBy("fuel_type", "severity").agg(count("*").alias("hours")) \
    .orderBy("fuel_type", "severity").show()

# High first, then Watch, then lowest risk
print("=== LIVE FORECAST: High-Severity Predicted Disruptions (top 5 by probability) ===")
display(live_pred.filter(col("severity") == "High")
    .select(date_format(col("timestamp"), "MM-dd-yyyy HH:mm:ss").alias("timestamp"),
            "fuel_type",
            format_string("%.1f%%", col("prob_arr").getItem(1) * 100).alias("disruption_prob"),
            spark_round(col("hourly_expected_mw"), 3).alias("hourly_expected_mw"),
            spark_round(col("predicted_mw"), 3).alias("predicted_mw"),
            spark_round(col("predicted_z"), 3).alias("predicted_z"),
            spark_round(col("temperature"), 1).alias("temp_c"),
            spark_round(col("wind_speed"), 1).alias("wind_ms"),
            spark_round(col("wind_gust"), 1).alias("gust_ms"))
    .orderBy(col("prob_arr").getItem(1).desc(), "timestamp").limit(5))

print("=== LIVE FORECAST: Watch Tier (top 5 by probability) ===")
display(live_pred.filter(col("severity") == "Watch")
    .select(date_format(col("timestamp"), "MM-dd-yyyy HH:mm:ss").alias("timestamp"),
            "fuel_type",
            format_string("%.1f%%", col("prob_arr").getItem(1) * 100).alias("disruption_prob"),
            spark_round(col("hourly_expected_mw"), 3).alias("hourly_expected_mw"),
            spark_round(col("predicted_mw"), 3).alias("predicted_mw"),
            spark_round(col("predicted_z"), 3).alias("predicted_z"),
            spark_round(col("temperature"), 1).alias("temp_c"),
            spark_round(col("wind_speed"), 1).alias("wind_ms"),
            spark_round(col("wind_gust"), 1).alias("gust_ms"))
    .orderBy(col("prob_arr").getItem(1).desc(), "timestamp").limit(5))

print("=== LIVE FORECAST: Lowest-Risk Non-Disruptions (5) ===")
display(live_pred.filter(col("will_disrupt") == 0)
    .select(date_format(col("timestamp"), "MM-dd-yyyy HH:mm:ss").alias("timestamp"),
            "fuel_type",
            format_string("%.1f%%", col("prob_arr").getItem(1) * 100).alias("disruption_prob"),
            spark_round(col("hourly_expected_mw"), 3).alias("hourly_expected_mw"),
            spark_round(col("predicted_mw"), 3).alias("predicted_mw"),
            spark_round(col("predicted_z"), 3).alias("predicted_z"),
            spark_round(col("temperature"), 1).alias("temp_c"),
            spark_round(col("wind_speed"), 1).alias("wind_ms"),
            spark_round(col("wind_gust"), 1).alias("gust_ms"))
    .orderBy(col("prob_arr").getItem(1).asc(), "timestamp").limit(5))

# ------ Prediction logging ------

# Verification keeps the newest predictions
PREDICTION_LOG = f"{DATA_DIR}/live_predictions.csv"
LOG_RETENTION_DAYS = MONITOR_LOG_RETENTION_DAYS   # shared retention policy
log_cols = ["logged_at", "timestamp", "fuel_type", "disruption_prob",
            "hourly_expected_mw", "predicted_mw", "predicted_z", "severity"]
log_rows = live_pred.filter(
    col("fuel_type").isin("Wind", "Solar") | (col("will_disrupt") == 1)
).select(
    lit(now_chicago.strftime("%Y-%m-%d %H:%M:%S")).alias("logged_at"),
    col("timestamp"), col("fuel_type"),
    col("prob_arr").getItem(1).alias("disruption_prob"),
    col("hourly_expected_mw"), col("predicted_mw"), col("predicted_z"), col("severity")
)

from io import StringIO

existing_log = ""
try:
    with open(PREDICTION_LOG, "r", encoding="utf-8") as f:
        existing_log = f.read()
except FileNotFoundError:
    pass
buf = StringIO()
writer = csv.writer(buf)
if not existing_log:
    writer.writerow(log_cols)
n_logged = 0
for r in log_rows.toLocalIterator():
    writer.writerow([round(r[c], 4) if c == "disruption_prob" else r[c] for c in log_cols])
    n_logged += 1
if existing_log:
    # Retention - delete rows whose forecast timestamp has aged out
    # also drops stray blank/header lines to set min/max for read/write operations
    cutoff = now_chicago - timedelta(days=LOG_RETENTION_DAYS)
    kept = StringIO()
    kept_writer = csv.writer(kept)
    kept_writer.writerow(log_cols)
    n_pruned = 0
    for row in csv.reader(StringIO(existing_log)):
        if not row or len(row) != len(log_cols) or row == log_cols:
            continue
        ts = pd.to_datetime(row[1], errors="coerce")
        if pd.isna(ts) or ts < cutoff:
            n_pruned += 1
            continue
        kept_writer.writerow(row)
    existing_log = kept.getvalue()
    if n_pruned:
        print(f"  pruned {n_pruned} log rows older than {LOG_RETENTION_DAYS} days")
with open(PREDICTION_LOG, "w", newline="", encoding="utf-8") as f:
    f.write(existing_log)
    if existing_log and not existing_log.endswith("\n"):
        f.write("\n")
    f.write(buf.getvalue())
n_prev = max(0, existing_log.count("\n") - 1) if existing_log else 0
print(f"\nLogged {n_logged} predictions to {PREDICTION_LOG} ({n_prev} existing rows preserved)")

# ------ Prediction verification ------

import os
import io
import zipfile

def load_ercot_credentials():
    creds = {"key": os.environ.get("ERCOT_API_KEY"),
             "username": os.environ.get("ERCOT_USERNAME"),
             "password": os.environ.get("ERCOT_PASSWORD")}
    mapping = {"ERCOT_API_KEY": "key", "ERCOT_USERNAME": "username",
               "ERCOT_PASSWORD": "password"}
    for path in ERCOT_ENV_FILES:
        try:
            with open(path, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith("#") or "=" not in line: continue
                    k, v = line.split("=", 1)
                    field = mapping.get(k.strip())
                    if field and not creds[field]: creds[field] = v
        except FileNotFoundError:
            continue
    missing = [k for k, v in creds.items() if not v]
    if missing:
        raise ValueError(f"Missing ERCOT credentials ({missing}) - set env vars or provide one of {ERCOT_ENV_FILES}")
    return creds

def ercot_get_token(creds):
    body = {"grant_type": "password", "client_id": ERCOT_CLIENT_ID,
            "username": creds["username"], "password": creds["password"],
            "scope": f"openid {ERCOT_CLIENT_ID} offline_access",
            "response_type": "id_token"}
    resp = requests.post(ERCOT_TOKEN_EP, data=body, headers={"Content-Type": "application/x-www-form-urlencoded"}, timeout=60)
    resp.raise_for_status()
    return resp.json()["access_token"]

def fetch_wind_solar_actuals(creds, token):
    """Latest hourly actuals from ERCOT: local hour-beginning timestamp + actual MW."""
    headers = {"User-Agent": "Mozilla/5.0", "Authorization": f"Bearer {token}", "Ocp-Apim-Subscription-Key": creds["key"]}
    frames = []

    for fuel, emil in ERCOT_REPORTS.items():
        listing = requests.get(f"{ERCOT_API_ROOT}archive/{emil}", headers=headers, params={"size": 1}, timeout=60)
        listing.raise_for_status()

        arts = listing.json().get("archives", [])
        if not arts:
            print(f"  {fuel} ({emil}): no archive files posted")
            continue

        dl = requests.get(arts[0]["_links"]["endpoint"]["href"], headers=headers, timeout=120)
        dl.raise_for_status()
        zf = zipfile.ZipFile(io.BytesIO(dl.content))
        csv_name = next(n for n in zf.namelist() if n.lower().endswith(".csv"))

        with zf.open(csv_name) as f:
            pdf = pd.read_csv(f)

        hour_begin = pdf["HOUR_ENDING"].astype(int) - 1
        ts = pd.to_datetime(pdf["DELIVERY_DATE"]) + pd.to_timedelta(hour_begin, unit="h")
        frames.append(pd.DataFrame({"timestamp": ts, "fuel_type": fuel, "actual_mw": pdf["SYSTEM_WIDE_GEN"].astype(float)}))
        
        print(f"  {fuel} ({emil}): {len(pdf)} hourly rows, {ts.min()} to {ts.max()}")
    if not frames:
        return pd.DataFrame(columns=["timestamp", "fuel_type", "actual_mw"])
    return pd.concat(frames, ignore_index=True)

# ------ Run verification ------
print("Loading ERCOT credentials...")
creds = load_ercot_credentials()
print("  OK (values never printed)")
print("Minting ROPC token...")
token = ercot_get_token(creds)
print("  OK")
print("\nFetching actual hourly generation (rolling 48h)...")
actuals = fetch_wind_solar_actuals(creds, token)

# Recent actuals vs climatology
clim_pdf = (climatology.filter(col("fuel_type").isin("Wind", "Solar"))
            .select("fuel_type", "hour_of_day", "hourly_expected_mw", "hourly_std_mw")
            .toPandas())

# Expected system generation per hour
sys_pdf = (climatology.groupBy("hour_of_day")
           .agg(spark_sum("hourly_expected_mw").alias("sys_expected_mw"))
           .toPandas())

sanity = actuals.copy()
sanity["hour_of_day"] = sanity["timestamp"].dt.hour
sanity = sanity.merge(clim_pdf, on=["fuel_type", "hour_of_day"], how="left")
sanity["actual_z"] = ((sanity["actual_mw"] - sanity["hourly_expected_mw"]) / sanity["hourly_std_mw"]).round(2)

# Keep only hours ERCOT has actually posted (files also contain future, unposted hours)
posted = sanity[sanity["actual_mw"].notna()]
sanity_view = posted.sort_values(["timestamp", "fuel_type"]).tail(12).copy()
sanity_view["timestamp"] = sanity_view["timestamp"].dt.strftime("%m-%d-%Y %H:%M:%S")

for c in ("actual_mw", "hourly_expected_mw", "hourly_std_mw", "actual_z"):
    sanity_view[c] = sanity_view[c].round(3)

print(f"\n=== Sanity: latest posted actual generation vs climatology "
      f"({len(posted)} posted rows, showing {len(sanity_view)}) ===")
display(spark.createDataFrame(sanity_view))

# ------ Verify elapsed predictions ------
now_local = pd.Timestamp.now(tz="America/Chicago").tz_localize(None)
try:
    log_pdf = pd.read_csv(PREDICTION_LOG)
except FileNotFoundError:
    log_pdf = pd.DataFrame()

if log_pdf.empty:
    print("\nNo prediction log yet - the live forecast cell writes to it on every run.")
else:
    log_pdf["logged_at"] = pd.to_datetime(log_pdf["logged_at"])
    log_pdf["timestamp"] = pd.to_datetime(log_pdf["timestamp"])
    elapsed = log_pdf[log_pdf["timestamp"] <= now_local].copy()

    # Keep only the newest predictions
    elapsed = (elapsed.sort_values("logged_at")
               .drop_duplicates(["timestamp", "fuel_type"], keep="last"))
    vs = elapsed[elapsed["fuel_type"].isin(["Wind", "Solar"])]
    print(f"\nElapsed predictions: {len(elapsed)} total, {len(vs)} wind/solar")

    # Drop the log's expected column
    merged = (vs.drop(columns=["hourly_expected_mw"])
              .merge(actuals, on=["timestamp", "fuel_type"], how="inner"))
    
    merged["hour_of_day"] = merged["timestamp"].dt.hour
    merged = merged.merge(clim_pdf, on=["fuel_type", "hour_of_day"], how="left")
    merged = merged.merge(sys_pdf, on="hour_of_day", how="left")
    merged["actual_z"] = ((merged["actual_mw"] - merged["hourly_expected_mw"]) / merged["hourly_std_mw"]).round(3)
    
    merged["actual_disruption"] = (merged["actual_z"].abs() >= ANOMALY_Z).astype(int)
    merged["actual_dev_share"] = ((merged["actual_mw"] - merged["hourly_expected_mw"]).abs() / merged["sys_expected_mw"]).round(5)
    
    merged["material_disruption"] = ((merged["actual_disruption"] == 1) & (merged["actual_dev_share"] >= WATCH_SHARE)).astype(int)
    
    merged["predicted_flag"] = (
        (merged["disruption_prob"] >= DISRUPTION_THRESHOLD)
        | (merged["fuel_type"].isin(VOLATILE_FUELS)
           & (merged["disruption_prob"] >= VOLATILE_PROB))).astype(int)

    if merged.empty:
        print("No elapsed wind/solar predictions overlap the 48h actuals window yet.")

    else:
        print(f"\nVerified rows: {len(merged)}\n")
        for fuel in ("Wind", "Solar"):
            sub = merged[merged["fuel_type"] == fuel]
            tp = int(((sub.predicted_flag == 1) & (sub.material_disruption == 1)).sum())
            fp = int(((sub.predicted_flag == 1) & (sub.material_disruption == 0)).sum())
            fn = int(((sub.predicted_flag == 0) & (sub.material_disruption == 1)).sum())
            tn = int(((sub.predicted_flag == 0) & (sub.material_disruption == 0)).sum())
            print(f"  {fuel}: TP {tp} / FP {fp} / FN {fn} (missed disruptions) / TN {tn}")

        missed = merged[(merged.predicted_flag == 0) & (merged.material_disruption == 1)].copy()
        if not missed.empty:
            out_ann = actuals.copy()
            out_ann["hour_of_day"] = out_ann["timestamp"].dt.hour
            out_ann = out_ann.merge(clim_pdf, on=["fuel_type", "hour_of_day"], how="left")
            out_ann["az"] = ((out_ann["actual_mw"] - out_ann["hourly_expected_mw"]) / out_ann["hourly_std_mw"])
            
            out_ann = (out_ann.dropna(subset=["az"]).sort_values(["fuel_type", "timestamp"]).reset_index(drop=True))
            out_ann["sf"] = out_ann["az"] <= OUTAGE_Z_BAR
            _psf = out_ann.groupby("fuel_type")["sf"].shift(1) == True
            _pts = out_ann.groupby("fuel_type")["timestamp"].shift(1)
            _adj = (out_ann["timestamp"] - _pts) == pd.Timedelta(hours=1)
            out_ann["new_run"] = out_ann["sf"] & ~(_psf & _adj)
            out_ann["run"] = out_ann["new_run"].cumsum()
            out_ann["run_len"] = 0
            out_ann.loc[out_ann["sf"], "run_len"] = (out_ann[out_ann["sf"]].groupby("run")["sf"].transform("size"))
            
            _out_keys = set(zip(
                out_ann.loc[out_ann["sf"] & (out_ann["run_len"] >= OUTAGE_MIN_HOURS), "fuel_type"],
                out_ann.loc[out_ann["sf"] & (out_ann["run_len"] >= OUTAGE_MIN_HOURS), "timestamp"]))
            
            missed["possible_outage"] = [(f, t) in _out_keys for f, t in zip(missed["fuel_type"], missed["timestamp"])]
            
            n_out = int(missed["possible_outage"].sum())
            print(f"\n=== Missed disruptions (predicted safe, actually disrupted) ==="
                  f"\n  of which {n_out} inside sustained-shortfall runs (possible outage/refueling)")
            
            missed_view = missed[["timestamp", "fuel_type", "disruption_prob", "severity",
                                  "actual_mw", "hourly_expected_mw", "actual_z", "actual_dev_share", "possible_outage"]].copy()
            
            missed_view["timestamp"] = missed_view["timestamp"].dt.strftime("%m-%d-%Y %H:%M:%S")
            missed_view = missed_view.round(3)
            display(spark.createDataFrame(missed_view))

        false_alarms = merged[(merged.predicted_flag == 1) & (merged.material_disruption == 0)]
        if not false_alarms.empty:
            print("\n=== False alarms (flagged, no actual disruption) ===")
            fa_view = false_alarms[["timestamp", "fuel_type", "disruption_prob", "severity", "actual_mw", "actual_z"]].copy()
            fa_view["timestamp"] = fa_view["timestamp"].dt.strftime("%m-%d-%Y %H:%M:%S")
            fa_view = fa_view.round(3)
            display(spark.createDataFrame(fa_view))

        VERIFIED_CSV = f"{DATA_DIR}/verified_wind_solar.csv"
        merged = merged.copy()
        merged["verified_at"] = now_local.strftime("%Y-%m-%d %H:%M:%S")
        keep_cols = ["verified_at", "timestamp", "fuel_type", "disruption_prob", "severity",
                     "predicted_mw", "predicted_z", "actual_mw", "hourly_expected_mw",
                     "hourly_std_mw", "actual_z", "actual_disruption", "actual_dev_share", "material_disruption"]
        
        try:
            prev = pd.read_csv(VERIFIED_CSV)
            prev["timestamp"] = pd.to_datetime(prev["timestamp"])
        except FileNotFoundError:
            prev = pd.DataFrame(columns=keep_cols)
        combined = (pd.concat([prev, merged[keep_cols]], ignore_index=True).sort_values("verified_at")
                    .drop_duplicates(["timestamp", "fuel_type"], keep="last"))
        combined.to_csv(VERIFIED_CSV, index=False)
        print(f"\nSaved {len(combined)} verified rows to {VERIFIED_CSV}")

# ------ Continuous monitor ------

import os
import io
import zipfile
from io import StringIO
from pyspark.sql.window import Window as SparkWindow
from pyspark.sql.functions import (
    lag as m_lag, max as m_max, format_string
)
from pyspark.ml.functions import vector_to_array as m_v2a

PREDICTION_LOG = f"{DATA_DIR}/live_predictions.csv"  # same file the live forecast writes
ALERTS_CSV = f"{DATA_DIR}/monitor_alerts.csv"
HEARTBEAT_CSV = f"{DATA_DIR}/monitor_heartbeat.csv"
ERRORS_CSV = f"{DATA_DIR}/monitor_errors.csv"


def _read_text(path):
    try:
        with open(path, "r", encoding="utf-8") as f:
            return f.read()
    except FileNotFoundError:
        return ""


def _write_text(path, text):
    with open(path, "w", newline="", encoding="utf-8") as f:
        f.write(text)

# Keeps noteworthy alerts saved in monitor_alerts.csv
def monitor_alert(cycle, level, message):
    """Attention-worthy alert: printed and kept in monitor_alerts.csv (read + rewrite)."""
    stamp = pd.Timestamp.now(tz="America/Chicago").strftime("%m-%d-%Y %H:%M:%S")
    print(f"  *** ALERT [{level}] {message}")
    existing = _read_text(ALERTS_CSV)
    if existing and not existing.endswith("\n"):
        existing += "\n"
    buf = StringIO()
    writer = csv.writer(buf)
    writer.writerow([stamp, cycle, level, message])  # Handles punctuation stuff
    _write_text(ALERTS_CSV, existing
                + ("" if existing else "alerted_at,cycle,level,message\n")
                + buf.getvalue())


def _with_retries(fn, label, attempts=3, backoff_s=15):
    last_err = None
    for a in range(1, attempts + 1):
        try:
            return fn()
        except Exception as e:
            last_err = e
            print(f"  {label} attempt {a}/{attempts} failed: {e}")
            if a < attempts:
                time.sleep(backoff_s * a)
    raise RuntimeError(f"{label} failed after {attempts} attempts: {last_err}")


def _sleep_seconds_until_next_cycle():
    now = pd.Timestamp.now(tz="America/Chicago")
    target = now.floor("h") + timedelta(minutes=MONITOR_CYCLE_MINUTE)
    if target <= now:
        target += timedelta(hours=1)
    return (target - now).total_seconds()


# ------ ERCOT Public API helpers ------


def _monitor_load_credentials():
    creds = {"key": os.environ.get("ERCOT_API_KEY"),
             "username": os.environ.get("ERCOT_USERNAME"),
             "password": os.environ.get("ERCOT_PASSWORD")}
    
    mapping = {"ERCOT_API_KEY": "key", "ERCOT_USERNAME": "username",
               "ERCOT_PASSWORD": "password"}
    
    for path in ERCOT_ENV_FILES:
        for line in _read_text(path).splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            field = mapping.get(k.strip())
            if field and not creds[field]:
                creds[field] = v 
    missing = [k for k, v in creds.items() if not v]
    if missing:
        raise ValueError(f"Missing ERCOT credentials {missing}; provide one of {ERCOT_ENV_FILES}")
    return creds


def _monitor_token(creds):
    body = {"grant_type": "password", "client_id": ERCOT_CLIENT_ID,
            "username": creds["username"], "password": creds["password"],
            "scope": f"openid {ERCOT_CLIENT_ID} offline_access", "response_type": "id_token"}
    resp = requests.post(ERCOT_TOKEN_EP, data=body, headers={"Content-Type": "application/x-www-form-urlencoded"}, timeout=60)
    resp.raise_for_status()
    return resp.json()["access_token"]


def _monitor_actuals(creds, token):
    """Latest hourly wind/solar actuals (rolling ~9 days) with local hour-beginning timestamps."""
    headers = {"User-Agent": "Mozilla/5.0", "Authorization": f"Bearer {token}",
               "Ocp-Apim-Subscription-Key": creds["key"]}
    frames = []

    for fuel, emil in ERCOT_REPORTS.items():
        listing = requests.get(
            f"{ERCOT_API_ROOT}archive/{emil}",
            headers=headers, params={"size": 1}, timeout=60)
        listing.raise_for_status()
        arts = listing.json().get("archives", [])

        if not arts:
            print(f"  {fuel}: no archive file posted")
            continue
        dl = requests.get(arts[0]["_links"]["endpoint"]["href"], headers=headers, timeout=120)
        dl.raise_for_status()
        zf = zipfile.ZipFile(io.BytesIO(dl.content))
        csv_name = next(n for n in zf.namelist() if n.lower().endswith(".csv"))

        with zf.open(csv_name) as f:
            pdf = pd.read_csv(f)
        ts = pd.to_datetime(pdf["DELIVERY_DATE"]) + pd.to_timedelta(
            pdf["HOUR_ENDING"].astype(int) - 1, unit="h")
        frames.append(pd.DataFrame({"timestamp": ts, "fuel_type": fuel, "actual_mw": pdf["SYSTEM_WIDE_GEN"].astype(float)}))
        
    if not frames:
        raise RuntimeError("No ERCOT actuals retrieved")
    return pd.concat(frames, ignore_index=True)


# ------ Cycle steps ------

def _monitor_momentum(actuals, rows):
    """Wind/Solar momentum features for forecast rows from posted NP4 actuals,
    matching the training-time masking (all other fuels score with mom = 0).
    Hours beyond the actuals window carry the most recent observed state forward."""
    clim_ws = (climatology.filter(col("fuel_type").isin(*MOM_FUELS))
               .select("fuel_type", "hour_of_day", "hourly_expected_mw", "hourly_std_mw")
               .toPandas())
    mz = actuals.copy()
    mz["hour_of_day"] = mz["timestamp"].dt.hour
    mz = mz.merge(clim_ws, on=["fuel_type", "hour_of_day"], how="left")
    mz["en_z"] = (mz["actual_mw"] - mz["hourly_expected_mw"]) / mz["hourly_std_mw"]
    mz = mz.dropna(subset=["en_z"]).sort_values("timestamp")
    series = {f: g.set_index("timestamp")["en_z"] for f, g in mz.groupby("fuel_type")}
    fc_ts = rows.select("timestamp").distinct().toPandas()["timestamp"]
    out = []

    for fuel in MOM_FUELS:
        s = series.get(fuel)
        if s is None or s.empty: continue
        last_hour = s.index.max()

        for t in fc_ts:
            lag = t - timedelta(hours=MOM_LAG_HOURS)
            mom24 = float(s.loc[lag]) if lag in s.index else float(s.iloc[-1])
            end = min(t - timedelta(hours=1), last_hour)
            window = s.loc[(s.index > end - timedelta(hours=MOM_WINDOW_HOURS))
                           & (s.index <= end)]
            out.append({"timestamp": t, "fuel_type": fuel, "mom_24h": mom24,
                        "mom_mean72": float(window.mean()) if len(window) else 0.0})
    return spark.createDataFrame(pd.DataFrame(out))


def _monitor_forecast_predictions(actuals):
    """Fetch the live forecast, score with the session's trained models, tier severity."""
    now_chi = pd.Timestamp.now(tz="America/Chicago").tz_localize(None).floor("h")
    fc_pdfs = []

    for city_name, lat, lon in CITIES:
        def fetch(lat=lat, lon=lon):
            resp = requests.get(
                "https://api.open-meteo.com/v1/forecast",
                params={"latitude": lat, "longitude": lon, "hourly": WEATHER_VARS,
                        "timezone": "America/Chicago", "forecast_days": 7},
                timeout=120)
            resp.raise_for_status()
            return resp.json()["hourly"]
        hourly = _with_retries(fetch, "forecast fetch")
        fc_pdfs.append(pd.DataFrame({
            "timestamp": hourly["time"],
            "temperature": hourly["temperature_2m"],
            "wind_speed": hourly["wind_speed_10m"],
            "wind_gust": hourly["wind_gusts_10m"],
            "solar_irradiance": hourly["shortwave_radiation"],
            "precipitation": hourly["precipitation"],
            "humidity": hourly["relative_humidity_2m"],
            "cloud_cover": hourly["cloud_cover"],
        }))

    fc = (spark.createDataFrame(pd.concat(fc_pdfs, ignore_index=True))
          .withColumn("timestamp", to_timestamp(col("timestamp")))
          .groupBy("timestamp").agg(
              avg("temperature").alias("temperature"),
              avg("wind_speed").alias("wind_speed"),
              avg("wind_gust").alias("wind_gust"),
              avg("solar_irradiance").alias("solar_irradiance"),
              avg("precipitation").alias("precipitation"),
              avg("humidity").alias("humidity"),
              avg("cloud_cover").alias("cloud_cover")))
    w = SparkWindow.partitionBy(lit(1)).orderBy(col("timestamp"))

    feat = (fc
        .withColumn("temp_delta_1h", col("temperature") - m_lag("temperature", 1).over(w))
        .withColumn("temp_3h_avg", avg("temperature").over(w.rowsBetween(-2, 0)))
        .withColumn("wind_3h_max", m_max("wind_speed").over(w.rowsBetween(-2, 0)))
        .withColumn("temp_extremity", spark_abs(col("temperature") - 15))
        .withColumn("temp_wind_interaction", col("temperature") * col("wind_speed") / 10))
    fuel_baselines = climatology.select("fuel_type", "hour_of_day",
                                        "hourly_expected_mw", "hourly_std_mw")
    
    rows = (feat
        .filter(col("timestamp") >= to_timestamp(lit(str(now_chi))))
        .withColumn("hour_of_day", hour(col("timestamp")))
        .join(fuel_baselines, "hour_of_day")
        .withColumn("sys_expected_mw",
                    spark_sum("hourly_expected_mw").over(SparkWindow.partitionBy("timestamp")))
        .na.drop())
    
    # Momentum features
    mom_df = _monitor_momentum(actuals, rows)
    rows = (rows.join(broadcast(mom_df), ["timestamp", "fuel_type"], "left")
            .na.fill({"mom_24h": 0.0, "mom_mean72": 0.0}))
    pred = clf_model.transform(rows)
    pred = pred.withColumn("prob_arr", m_v2a(col("probability")))
    pred = pred.withColumn("will_disrupt",
        when(col("prob_arr").getItem(1) >= DISRUPTION_THRESHOLD, 1).otherwise(0))
    pred = reg_model.transform(
        pred.drop("fuel_type_idx", "features", "prediction", "rawPrediction", "probability")
    ).withColumn("predicted_mw", spark_round(col("prediction"), 0)).drop("prediction")
    
    # Downtime hours
    pred = pred.withColumn(
        "predicted_mw",
        when(col("hourly_std_mw") < 5.0, col("hourly_expected_mw")).otherwise(col("predicted_mw"))
    )
    pred = pred.withColumn("predicted_z",
        spark_round((col("predicted_mw") - col("hourly_expected_mw")) / col("hourly_std_mw"), 2))
    pred = pred.withColumn("dev_share",
        spark_abs(col("predicted_mw") - col("hourly_expected_mw")) / col("sys_expected_mw"))
    pred = pred.withColumn("direction",
        when(col("predicted_mw") < col("hourly_expected_mw"), "shortfall").otherwise("surplus"))
    _vol = col("fuel_type").isin(*VOLATILE_FUELS)
    _p1 = col("prob_arr").getItem(1)

    pred = pred.withColumn("severity",
        when((_vol & (_p1 >= VOLATILE_PROB) & (spark_abs(col("predicted_z")) >= HIGH_Z) & (col("dev_share") >= VOLATILE_SHARE))
              | ((~_vol) & (col("will_disrupt") == 1) & (spark_abs(col("predicted_z")) >= HIGH_Z) & (col("dev_share") >= HIGH_SHARE)), "High")
        
        .when((_vol & (_p1 >= VOLATILE_PROB) & (spark_abs(col("predicted_z")) >= VOLATILE_Z) & (col("dev_share") >= VOLATILE_SHARE))
              | ((~_vol) & (col("will_disrupt") == 1) & (spark_abs(col("predicted_z")) >= 0.4) & (col("dev_share") >= WATCH_SHARE)), "Watch")
        
        .when((col("will_disrupt") == 1)
              | (_vol & (_p1 >= VOLATILE_PROB)), "Dropped")
        .otherwise("None"))
    return pred


def _monitor_log(pred, logged_at):
    """Log Wind/Solar rows (all severities) + flagged rows of any fuel. Read + rewrite,
    never append mode, so any output directory works. Rows whose forecast timestamp is
    older than MONITOR_LOG_RETENTION_DAYS are pruned (plain deletion, no archive)."""
    log_cols = ["logged_at", "timestamp", "fuel_type", "disruption_prob",
                "hourly_expected_mw", "predicted_mw", "predicted_z", "severity"]
    log_rows = pred.filter(
        col("fuel_type").isin("Wind", "Solar") | (col("will_disrupt") == 1)
    ).select(
        lit(logged_at.strftime("%Y-%m-%d %H:%M:%S")).alias("logged_at"),
        col("timestamp"), col("fuel_type"),
        col("prob_arr").getItem(1).alias("disruption_prob"),
        col("hourly_expected_mw"), col("predicted_mw"), col("predicted_z"), col("severity"))
    existing = _read_text(PREDICTION_LOG)
    buf = StringIO()
    writer = csv.writer(buf)
    if not existing:
        writer.writerow(log_cols)   # header only when creating the log
    n_new = 0
    for r in log_rows.toLocalIterator():
        writer.writerow([round(r[c], 4) if c == "disruption_prob" else r[c] for c in log_cols])
        n_new += 1
    if existing:
        cutoff = logged_at - timedelta(days=MONITOR_LOG_RETENTION_DAYS)
        kept = StringIO()
        kept_writer = csv.writer(kept)
        kept_writer.writerow(log_cols)
        n_pruned = 0
        for row in csv.reader(StringIO(existing)):
            if not row or len(row) != len(log_cols) or row == log_cols:
                continue
            ts = pd.to_datetime(row[1], errors="coerce")
            if pd.isna(ts) or ts < cutoff:
                n_pruned += 1
                continue
            kept_writer.writerow(row)
        existing = kept.getvalue()
        if n_pruned:
            print(f"  pruned {n_pruned} log rows older than {MONITOR_LOG_RETENTION_DAYS} days")
    _write_text(PREDICTION_LOG, existing + buf.getvalue())
    return n_new


def _monitor_verify(actuals, now_chi):
    """Verify elapsed wind/solar predictions against ERCOT actuals; persist verified rows."""
    clim_pdf = (climatology.filter(col("fuel_type").isin("Wind", "Solar"))
                .select("fuel_type", "hour_of_day", "hourly_expected_mw", "hourly_std_mw")
                .toPandas())
    
    # Expected system generation per hour
    sys_pdf = (climatology.groupBy("hour_of_day")
               .agg(spark_sum("hourly_expected_mw").alias("sys_expected_mw"))
               .toPandas())
    log_pdf = pd.read_csv(PREDICTION_LOG)
    
    # defensive - drop any embedded header/blank rows, then parse timestamps
    log_pdf = log_pdf[pd.to_datetime(log_pdf["logged_at"], errors="coerce").notna()].copy()
    log_pdf["logged_at"] = pd.to_datetime(log_pdf["logged_at"])
    log_pdf["timestamp"] = pd.to_datetime(log_pdf["timestamp"])
    elapsed = (log_pdf[log_pdf["timestamp"] <= now_chi]
               .sort_values("logged_at", kind="stable")
               .drop_duplicates(["timestamp", "fuel_type"], keep="last"))
    
    vs = elapsed[elapsed["fuel_type"].isin(["Wind", "Solar"])]
    merged = (vs.drop(columns=["hourly_expected_mw"])
              .merge(actuals, on=["timestamp", "fuel_type"], how="inner"))
    merged = merged[merged["actual_mw"].notna()].copy()
    merged["hour_of_day"] = merged["timestamp"].dt.hour
    merged = merged.merge(clim_pdf, on=["fuel_type", "hour_of_day"], how="left")
    merged = merged.merge(sys_pdf, on="hour_of_day", how="left")
    merged["actual_z"] = ((merged["actual_mw"] - merged["hourly_expected_mw"])
                          / merged["hourly_std_mw"]).round(3)
    merged["actual_disruption"] = (merged["actual_z"].abs() >= ANOMALY_Z).astype(int)
    merged["actual_dev_share"] = ((merged["actual_mw"] - merged["hourly_expected_mw"]).abs()
                                  / merged["sys_expected_mw"]).round(5)
    merged["material_disruption"] = ((merged["actual_disruption"] == 1)
                                     & (merged["actual_dev_share"] >= WATCH_SHARE)).astype(int)
    merged["predicted_flag"] = (
        (merged["disruption_prob"] >= DISRUPTION_THRESHOLD)
        | (merged["fuel_type"].isin(VOLATILE_FUELS)
           & (merged["disruption_prob"] >= VOLATILE_PROB))).astype(int)
    
    summary = {}
    missed = merged[(merged.predicted_flag == 0) & (merged.material_disruption == 1)]
    out_ann = actuals.copy()
    out_ann["hour_of_day"] = out_ann["timestamp"].dt.hour
    out_ann = out_ann.merge(clim_pdf, on=["fuel_type", "hour_of_day"], how="left")
    out_ann["az"] = ((out_ann["actual_mw"] - out_ann["hourly_expected_mw"])
                     / out_ann["hourly_std_mw"])
    out_ann = (out_ann.dropna(subset=["az"])
               .sort_values(["fuel_type", "timestamp"]).reset_index(drop=True))
    out_ann["sf"] = out_ann["az"] <= OUTAGE_Z_BAR
    _psf = out_ann.groupby("fuel_type")["sf"].shift(1) == True
    _pts = out_ann.groupby("fuel_type")["timestamp"].shift(1)
    _adj = (out_ann["timestamp"] - _pts) == pd.Timedelta(hours=1)
    out_ann["new_run"] = out_ann["sf"] & ~(_psf & _adj)
    out_ann["run"] = out_ann["new_run"].cumsum()
    out_ann["run_len"] = 0
    out_ann.loc[out_ann["sf"], "run_len"] = (out_ann[out_ann["sf"]]
                                             .groupby("run")["sf"].transform("size"))
    _out_keys = set(zip(out_ann.loc[out_ann["sf"] & (out_ann["run_len"] >= OUTAGE_MIN_HOURS), "fuel_type"],
                        out_ann.loc[out_ann["sf"] & (out_ann["run_len"] >= OUTAGE_MIN_HOURS), "timestamp"]))
    if len(missed):
        missed = missed.copy()
        missed["possible_outage"] = [(f, t) in _out_keys
                                     for f, t in zip(missed["fuel_type"], missed["timestamp"])]
    for fuel in ("Wind", "Solar"):
        sub = merged[merged["fuel_type"] == fuel]
        summary[fuel] = {
            "verified": len(sub),
            "tp": int(((sub.predicted_flag == 1) & (sub.material_disruption == 1)).sum()),
            "fp": int(((sub.predicted_flag == 1) & (sub.material_disruption == 0)).sum()),
            "fn": int(((sub.predicted_flag == 0) & (sub.material_disruption == 1)).sum()),
            "tn": int(((sub.predicted_flag == 0) & (sub.material_disruption == 0)).sum()),
        }
    if not merged.empty:
        verified_csv = f"{DATA_DIR}/verified_wind_solar.csv"
        merged_out = merged.copy()
        merged_out["verified_at"] = now_chi.strftime("%Y-%m-%d %H:%M:%S")
        keep = ["verified_at", "timestamp", "fuel_type", "disruption_prob", "severity",
                "predicted_mw", "predicted_z", "actual_mw", "hourly_expected_mw",
                "hourly_std_mw", "actual_z", "actual_disruption", "actual_dev_share",
                "material_disruption"]
        try:
            prev = pd.read_csv(verified_csv)
            prev["timestamp"] = pd.to_datetime(prev["timestamp"])
        except FileNotFoundError:
            prev = pd.DataFrame(columns=keep)
        combined = (pd.concat([prev, merged_out[keep]], ignore_index=True)
                    .sort_values("verified_at")
                    .drop_duplicates(["timestamp", "fuel_type"], keep="last"))
        combined.to_csv(verified_csv, index=False)
    return summary, missed


# ------ Main loop ------

def run_monitor(max_cycles=None):
    """Run monitor cycles: first immediately, then at :57 of every hour.
    max_cycles limits the number of cycles; None runs until interrupted."""
    cycle = 0
    print(f"Monitor started at {pd.Timestamp.now(tz='America/Chicago').strftime('%m-%d-%Y %H:%M:%S')} Chicago "
          f"(cycles at :{MONITOR_CYCLE_MINUTE:02d} past each hour; interrupt to stop)")
    
    try:
        while True:
            cycle += 1
            stamp = pd.Timestamp.now(tz="America/Chicago").strftime("%m-%d-%Y %H:%M:%S")
            print(f"\n===== Cycle {cycle} at {stamp} =====")
            alerts = 0

            try:
                # ERCOT actuals once per cycle
                creds = _with_retries(_monitor_load_credentials, "credentials")
                token = _with_retries(lambda: _monitor_token(creds), "ERCOT token")
                actuals = _with_retries(lambda: _monitor_actuals(creds, token), "ERCOT actuals")

                # Forecast + prediction + logging
                pred = _with_retries(lambda: _monitor_forecast_predictions(actuals), "forecast")
                n_rows = pred.count()
                n_high = pred.filter(col("severity") == "High").count()
                n_watch = pred.filter(col("severity") == "Watch").count()
                logged_at = pd.Timestamp.now(tz="America/Chicago").tz_localize(None)
                n_new = _with_retries(lambda: _monitor_log(pred, logged_at), "prediction log")
                print(f"  {n_rows} forecast rows | High {n_high} | Watch {n_watch} | logged {n_new} new predictions")

                if n_high > 0:
                    highs = (pred.filter(col("severity") == "High").select("timestamp", "fuel_type",
                                    format_string("%.1f%%", col("prob_arr").getItem(1) * 100).alias("prob"),
                                     "predicted_mw", "hourly_expected_mw", "predicted_z", "direction",
                                     format_string("%.2f%%", col("dev_share") * 100).alias("grid_share")).orderBy("timestamp").toPandas())
                    
                    for _, r in highs.iterrows():
                        msg = (f"High-severity disruption predicted: {r['fuel_type']} at "
                               f"{r['timestamp'].strftime('%m-%d-%Y %H:%M:%S')} "
                               f"(prob {r['prob']}, pred {r['predicted_mw']:.1f} MW vs expected "
                               f"{r['hourly_expected_mw']:.1f} MW, z {r['predicted_z']}, "
                               f"{r['direction']}, {r['grid_share']} of grid)")
                        monitor_alert(cycle, "HIGH", msg)
                        alerts += 1

                # Verification of elapsed predictions
                summary, missed = _with_retries(
                    lambda: _monitor_verify(actuals, logged_at), "verification")
                
                for fuel, s in summary.items():
                    print(f"  {fuel}: verified {s['verified']} | TP {s['tp']} | FP {s['fp']} | "
                          f"FN {s['fn']} | TN {s['tn']}")
                    
                if len(missed) > 0:
                    for _, r in missed.iterrows():
                        direction = ("surplus" if r["actual_mw"] >= r["hourly_expected_mw"]
                                     else "shortfall")
                        dev_mw = round(abs(r["actual_mw"] - r["hourly_expected_mw"]), 3)
                        note = (" [possible outage/refueling: sustained shortfall]"
                                if r.get("possible_outage") else "")
                        msg = (f"Missed disruption: {r['fuel_type']} at "
                               f"{r['timestamp'].strftime('%m-%d-%Y %H:%M:%S')} - "
                               f"model predicted safe (prob {r['disruption_prob']:.1%}, "
                               f"forecast {round(r['predicted_mw'], 1)} MW), but actual was "
                               f"{round(r['actual_mw'], 3)} MW vs {round(r['hourly_expected_mw'], 3)} MW "
                               f"expected (z {round(r['actual_z'], 2)}, {direction} of {dev_mw} MW, "
                               f"{r['actual_dev_share']:.2%} of expected grid){note}")
                        monitor_alert(cycle, "MISSED", msg)
                        alerts += 1

                pd.DataFrame([{"cycle": cycle, "at": stamp, "status": "ok",
                                "alerts": alerts}]).to_csv(HEARTBEAT_CSV, index=False)
                
                print(f"  cycle ok | {alerts} alert(s)")
            except Exception as e:
                print(f"  CYCLE FAILED: {e}")
                monitor_alert(cycle, "ERROR", f"cycle failed: {e}")

                try:
                    err = pd.DataFrame([{"at": stamp, "cycle": cycle, "error": str(e)[:500]}])

                    try:
                        prev = pd.read_csv(ERRORS_CSV)
                        err = pd.concat([prev, err], ignore_index=True)
                    except FileNotFoundError: pass
                    
                    err.to_csv(ERRORS_CSV, index=False)
                except Exception: pass
            if max_cycles is not None and cycle >= max_cycles:
                print(f"\nMonitor stopping after {cycle} cycle(s) (max_cycles={max_cycles}).")
                break

            sleep_s = _sleep_seconds_until_next_cycle()
            print(f"  sleeping {sleep_s / 60:.1f} min until :{MONITOR_CYCLE_MINUTE:02d} of next hour")
            time.sleep(sleep_s)
    except KeyboardInterrupt:
        print(f"\nMonitor stopped by user after {cycle} cycle(s).")

run_monitor(max_cycles=MONITOR_MAX_CYCLES)