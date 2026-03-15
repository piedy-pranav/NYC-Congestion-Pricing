from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType
import pandas as pd
import numpy as np
import subprocess, os
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import matplotlib.patches as mpatches
from matplotlib.colors import LinearSegmentedColormap
import warnings
warnings.filterwarnings('ignore')

spark = SparkSession.builder \
    .appName("nyc_viz") \
    .config("spark.driver.memory", "8g") \
    .config("spark.sql.shuffle.partitions", "32") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

BUCKET    = "gs://msba405-nyc-mobility-data"
RAW       = f"{BUCKET}/raw"
PROCESSED = f"{BUCKET}/processed"
OUTPUT    = f"{BUCKET}/output"

os.makedirs("/tmp/plots", exist_ok=True)

subprocess.run(["gsutil", "cp", f"{RAW}/lookup/taxi_zone_lookup.csv", "/tmp/taxi_zone_lookup.csv"], check=True)
lookup = pd.read_csv("/tmp/taxi_zone_lookup.csv")
fact   = spark.read.parquet(f"{PROCESSED}/fact_hourly_mobility")

# SEASONALITY FIX: Both periods are now Jan–Aug (8 months each)
PRE_MONTHS  = 8
POST_MONTHS = 8

STYLE = {
    'crz':     '#e63946',
    'noncrz':  '#457b9d',
    'subway':  '#2a9d8f',
    'neutral': '#6c757d',
    'pos':     '#2a9d8f',
    'neg':     '#e63946',
    'bg':      '#f8f9fa',
    'line':    '#2b2d42',
}

borough_colors = {
    "Manhattan":    "#e63946",
    "Brooklyn":     "#457b9d",
    "Queens":       "#2a9d8f",
    "Bronx":        "#f4a261",
    "Staten Island":"#6c757d",
    "EWR":          "#adb5bd",
}

plt.rcParams.update({
    'font.family':      'sans-serif',
    'axes.spines.top':  False,
    'axes.spines.right':False,
    'axes.grid':        True,
    'grid.alpha':       0.25,
    'grid.color':       '#cccccc',
    'figure.facecolor': STYLE['bg'],
    'axes.facecolor':   STYLE['bg'],
})

def save_plot(name):
    local = f"/tmp/plots/{name}"
    plt.savefig(local, dpi=150, bbox_inches='tight')
    plt.close()
    subprocess.run(["gsutil", "cp", local, f"{OUTPUT}/plots/{name}"], check=True)
    print(f"    Saved {name}")

print("Pulling data from fact table...")

monthly = fact.groupBy("year","month","in_crz") \
    .agg(F.sum("trip_count").alias("trips")) \
    .toPandas()
monthly["period"] = pd.to_datetime(
    monthly["year"].astype(str) + "-" + monthly["month"].astype(str).str.zfill(2)
)
monthly = monthly.sort_values("period")

zone_monthly = fact.filter(F.col("in_crz") == True) \
    .groupBy("PULocationID","pre_post_flag") \
    .agg(F.sum("trip_count").alias("total_trips")) \
    .withColumn("monthly_avg_trips",
        F.when(F.col("pre_post_flag") == "pre", F.col("total_trips") / PRE_MONTHS)
         .otherwise(F.col("total_trips") / POST_MONTHS)
    ).toPandas()

zone_pivot = zone_monthly.pivot(
    index="PULocationID", columns="pre_post_flag", values="monthly_avg_trips"
).reset_index().dropna()
zone_pivot["pct_change"] = ((zone_pivot["post"] - zone_pivot["pre"]) / zone_pivot["pre"] * 100).round(2)
zone_pivot = zone_pivot.merge(
    lookup[["LocationID","Zone","Borough"]], left_on="PULocationID", right_on="LocationID", how="left"
).dropna(subset=["Zone"])

zone_subway = fact.filter(
    (F.col("in_crz") == True) & (F.col("subway_ridership").isNotNull())
).groupBy("PULocationID","pre_post_flag") \
    .agg(F.sum("subway_ridership").alias("total_subway")) \
    .withColumn("monthly_avg",
        F.when(F.col("pre_post_flag") == "pre", F.col("total_subway") / PRE_MONTHS)
         .otherwise(F.col("total_subway") / POST_MONTHS)
    ).toPandas()

subway_pivot = zone_subway.pivot(
    index="PULocationID", columns="pre_post_flag", values="monthly_avg"
).reset_index().dropna()
subway_pivot["subway_pct_change"] = ((subway_pivot["post"] - subway_pivot["pre"]) / subway_pivot["pre"] * 100).round(2)

scatter_df = zone_pivot[["PULocationID","pct_change","Zone","pre","post"]].merge(
    subway_pivot[["PULocationID","subway_pct_change"]], on="PULocationID", how="inner"
).merge(lookup[["LocationID","Borough"]], left_on="PULocationID", right_on="LocationID", how="left")

lookup_borough = lookup[["LocationID","Borough"]].rename(
    columns={"LocationID":"PULocationID","Borough":"tlc_borough"}
).copy()
lookup_borough["PULocationID"] = lookup_borough["PULocationID"].astype(int)
lookup_borough["tlc_borough"]  = lookup_borough["tlc_borough"].fillna("Unknown").astype(str)
lookup_spark = spark.createDataFrame(lookup_borough)
fact_with_borough = fact.join(F.broadcast(lookup_spark), on="PULocationID", how="left")

hourly_borough = fact_with_borough.filter(F.col("in_crz") == True) \
    .groupBy("hour","pre_post_flag","tlc_borough") \
    .agg(F.avg("trip_count").alias("avg_trips")) \
    .toPandas()

modal = fact.filter(
    (F.col("in_crz") == True) & (F.col("modal_shift_index").isNotNull())
).groupBy("year","month") \
    .agg(F.avg("modal_shift_index").alias("avg_modal_shift")) \
    .toPandas()
modal["period"] = pd.to_datetime(
    modal["year"].astype(str) + "-" + modal["month"].astype(str).str.zfill(2)
)
modal = modal.sort_values("period")

subway_m = fact.filter(F.col("subway_ridership").isNotNull()) \
    .groupBy("year","month","in_crz") \
    .agg(F.sum("subway_ridership").alias("ridership")) \
    .toPandas()
subway_m["period"] = pd.to_datetime(
    subway_m["year"].astype(str) + "-" + subway_m["month"].astype(str).str.zfill(2)
)
subway_m = subway_m.sort_values("period")

borough_sum = fact_with_borough.groupBy("tlc_borough","pre_post_flag") \
    .agg(F.sum("trip_count").alias("total_trips"), F.avg("avg_fare").alias("avg_fare")) \
    .withColumn("monthly_avg_trips",
        F.when(F.col("pre_post_flag") == "pre", F.col("total_trips") / PRE_MONTHS)
         .otherwise(F.col("total_trips") / POST_MONTHS)
    ).toPandas()

gap = fact.filter(
    (F.col("in_crz") == True) & (F.col("pre_post_flag") == "post")
).groupBy("PULocationID") \
    .agg(
        F.sum("trip_count").alias("total_trips"),
        F.sum(F.col("mobility_gap_flag").cast(IntegerType())).alias("gap_hours")
    ) \
    .withColumn("gap_pct", F.round(F.col("gap_hours") / F.col("total_trips") * 100, 2)) \
    .filter(F.col("gap_pct") > 0) \
    .orderBy(F.desc("gap_pct")).limit(15).toPandas()
gap = gap.merge(
    lookup[["LocationID","Zone"]], left_on="PULocationID", right_on="LocationID", how="left"
).dropna(subset=["Zone"])

heatmap_data = fact.filter(F.col("in_crz") == True) \
    .groupBy("year","month","hour") \
    .agg(F.avg("trip_count").alias("avg_trips")) \
    .toPandas()
heatmap_data["period_label"] = (
    heatmap_data["year"].astype(str) + "-" + heatmap_data["month"].astype(str).str.zfill(2)
)

print("Data pulled. Generating plots...")

# ═══════════════════════════════════════════
# PLOT 1: HERO
# ═══════════════════════════════════════════
print("Plot 1: Hero narrative chart...")
crz_m    = monthly[monthly["in_crz"] == True].copy()
noncrz_m = monthly[monthly["in_crz"] == False].copy()
sub_crz  = subway_m[subway_m["in_crz"] == True].copy()

fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(16, 12), sharex=True,
                                gridspec_kw={'height_ratios': [3, 2]})
fig.patch.set_facecolor(STYLE['bg'])
ax1.fill_between(crz_m["period"], crz_m["trips"]/1e6, alpha=0.15, color=STYLE['crz'])
ax1.plot(crz_m["period"], crz_m["trips"]/1e6, color=STYLE['crz'], linewidth=2.5,
         marker="o", markersize=5, label="Ride-hail in Congestion Zone")
ax1.fill_between(noncrz_m["period"], noncrz_m["trips"]/1e6, alpha=0.10, color=STYLE['noncrz'])
ax1.plot(noncrz_m["period"], noncrz_m["trips"]/1e6, color=STYLE['noncrz'], linewidth=2.5,
         marker="o", markersize=5, label="Ride-hail Outside Zone")
ax2.fill_between(sub_crz["period"], sub_crz["ridership"]/1e6, alpha=0.2, color=STYLE['subway'])
ax2.plot(sub_crz["period"], sub_crz["ridership"]/1e6, color=STYLE['subway'], linewidth=2.5,
         marker="s", markersize=5, label="Subway in Congestion Zone")
for ax in [ax1, ax2]:
    ax.axvline(pd.Timestamp("2025-01-05"), color=STYLE['line'], linestyle="--", linewidth=1.8, zorder=5)
    ax.axvspan(pd.Timestamp("2025-01-05"), crz_m["period"].max(), alpha=0.05, color=STYLE['line'])
ax1.annotate("NYC Congestion\nPricing Starts\nJan 5, 2025",
             xy=(pd.Timestamp("2025-01-05"), crz_m["trips"].max()/1e6 * 0.92),
             xytext=(pd.Timestamp("2024-05-01"), crz_m["trips"].max()/1e6 * 0.97),
             arrowprops=dict(arrowstyle="->", color=STYLE['line'], lw=1.5),
             fontsize=10, color=STYLE['line'], fontweight='bold')
ax1.set_ylabel("Monthly Trips (Millions)", fontsize=11)
ax2.set_ylabel("Monthly Ridership (Millions)", fontsize=11)
ax1.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{x:.1f}M"))
ax2.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{x:.1f}M"))
ax1.legend(fontsize=10)
ax2.legend(fontsize=10)
fig.suptitle("NYC Congestion Pricing Shifted Riders from Uber/Lyft to Subway\n"
             "January–August 2024 vs January–August 2025", fontsize=15, fontweight="bold", y=0.98)
plt.tight_layout()
save_plot("01_hero_narrative.png")

# ═══════════════════════════════════════════
# PLOT 2: HEATMAP
# ═══════════════════════════════════════════
print("Plot 2: Heatmap...")
heatmap_pivot = heatmap_data.pivot_table(
    index="hour", columns="period_label", values="avg_trips"
).sort_index()
fig, ax = plt.subplots(figsize=(18, 7))
fig.patch.set_facecolor(STYLE['bg'])
cmap = LinearSegmentedColormap.from_list("custom", ["#f0f4f8", "#457b9d", "#1d3557"], N=256)
im = ax.imshow(heatmap_pivot.values, aspect='auto', cmap=cmap, interpolation='nearest')
cols = list(heatmap_pivot.columns)
policy_idx = next((i for i, c in enumerate(cols) if c >= "2025-01"), None)
if policy_idx:
    ax.axvline(policy_idx - 0.5, color=STYLE['crz'], linewidth=2.5, linestyle='--')
    ax.text(policy_idx + 0.3, 1.5, "← Congestion\n   Pricing\n   Starts",
            color=STYLE['crz'], fontsize=9, fontweight='bold', va='top')
ax.set_xticks(range(len(cols)))
ax.set_xticklabels(cols, rotation=45, ha='right', fontsize=8)
ax.set_yticks(range(0, 24, 2))
ax.set_yticklabels([f"{h:02d}:00" for h in range(0, 24, 2)], fontsize=9)
ax.set_title("When Are People Riding? — Average Trips per Zone per Hour\n"
             "Congestion Zone Only | Darker = More Ride-Hail Activity", fontsize=13, fontweight='bold')
plt.colorbar(im, ax=ax, fraction=0.02, pad=0.01).set_label("Avg Trips per Zone-Hour", fontsize=9)
plt.tight_layout()
save_plot("02_heatmap_hour_month.png")

# ═══════════════════════════════════════════
# PLOT 3: SCATTER
# ═══════════════════════════════════════════
print("Plot 3: Scatter zone impact...")
fig, ax = plt.subplots(figsize=(14, 9))
fig.patch.set_facecolor(STYLE['bg'])
sizes = ((scatter_df["pre"] / scatter_df["pre"].max()) * 300 + 30).clip(lower=30)
ax.scatter(scatter_df["pct_change"], scatter_df["subway_pct_change"], s=sizes,
           color=STYLE['crz'], alpha=0.65, edgecolors='white', linewidth=0.8, zorder=5)
ax.axhline(0, color=STYLE['line'], linewidth=0.8, alpha=0.4)
ax.axvline(0, color=STYLE['line'], linewidth=0.8, alpha=0.4)
ax.set_xlim(-14, 2); ax.set_ylim(-7, 18)
ax.text(0.02, 0.98, "✓  Ride-hail drops, subway gains\n    Modal shift occurred",
        transform=ax.transAxes, fontsize=9, va='top', color=STYLE['subway'], fontweight='bold',
        bbox=dict(boxstyle='round,pad=0.4', facecolor='#e8f8f5', alpha=0.85))
ax.text(0.60, 0.04, "✗  Both modes drop\n    Mobility desert",
        transform=ax.transAxes, fontsize=9, va='bottom', color=STYLE['crz'], fontweight='bold',
        bbox=dict(boxstyle='round,pad=0.4', facecolor='#fde8ea', alpha=0.85))
for _, row in scatter_df.nsmallest(6, "pct_change").iterrows():
    ax.annotate(row["Zone"], xy=(row["pct_change"], row["subway_pct_change"]),
                xytext=(row["pct_change"] + 0.3, row["subway_pct_change"] + 0.6),
                fontsize=8, color=STYLE['line'], arrowprops=dict(arrowstyle="-", color="#aaa", lw=0.8))
ax.set_xlabel("% Change in Monthly Ride-Hail Trips (Pre → Post Pricing)", fontsize=11)
ax.set_ylabel("% Change in Monthly Subway Ridership (Pre → Post Pricing)", fontsize=11)
ax.set_title("Did Subway Absorb the Displaced Ride-Hail Trips?\n"
             "Each bubble = one CRZ zone | Bubble size = pre-pricing trip volume", fontsize=13, fontweight='bold')
plt.tight_layout()
save_plot("03_scatter_zone_impact.png")

# ═══════════════════════════════════════════
# PLOT 4: SMALL MULTIPLES
# ═══════════════════════════════════════════
print("Plot 4: Small multiples...")
boroughs = ["Manhattan","Brooklyn","Queens","Bronx"]
fig, axes = plt.subplots(2, 2, figsize=(15, 10), sharey=False)
fig.patch.set_facecolor(STYLE['bg'])
axes = axes.flatten()
for i, borough in enumerate(boroughs):
    ax = axes[i]
    ax.set_facecolor(STYLE['bg'])
    data = hourly_borough[hourly_borough["tlc_borough"] == borough]
    pre  = data[data["pre_post_flag"] == "pre"].sort_values("hour")
    post = data[data["pre_post_flag"] == "post"].sort_values("hour")
    if len(pre) > 0 and len(post) > 0:
        ax.fill_between(pre["hour"],  pre["avg_trips"],  alpha=0.2, color=STYLE['noncrz'])
        ax.fill_between(post["hour"], post["avg_trips"], alpha=0.2, color=STYLE['crz'])
        ax.plot(pre["hour"],  pre["avg_trips"],  color=STYLE['noncrz'], linewidth=2,
                label="Before pricing (Jan–Aug 2024)")
        ax.plot(post["hour"], post["avg_trips"], color=STYLE['crz'],    linewidth=2,
                label="After pricing (Jan–Aug 2025)")
        for rush in [(7,10),(17,20)]:
            ax.axvspan(rush[0], rush[1], alpha=0.07, color='orange')
        if pre["avg_trips"].max() > 0:
            drop_pct = (post["avg_trips"].max() - pre["avg_trips"].max()) / pre["avg_trips"].max() * 100
            ax.text(0.97, 0.95, f"Peak drop: {drop_pct:+.1f}%", transform=ax.transAxes,
                    ha='right', va='top', fontsize=9, color=STYLE['crz'], fontweight='bold',
                    bbox=dict(boxstyle='round,pad=0.3', facecolor='#fde8ea', alpha=0.8))
    ax.set_title(borough, fontsize=12, fontweight='bold',
                 color=borough_colors.get(borough, STYLE['line']))
    ax.set_xlabel("Hour of Day", fontsize=9)
    ax.set_ylabel("Avg Trips per Zone-Hour", fontsize=9)
    ax.set_xticks(range(0, 24, 3))
    ax.set_xticklabels([f"{h:02d}:00" for h in range(0, 24, 3)], rotation=30, fontsize=8)
    ax.legend(fontsize=8)
fig.suptitle("How Did Congestion Pricing Change When People Take Rides?\n"
             "Hourly Ride-Hail Demand Before vs After January 5, 2025 | Orange = Rush Hours",
             fontsize=13, fontweight='bold', y=1.01)
plt.tight_layout()
save_plot("04_small_multiples_hourly.png")

# ═══════════════════════════════════════════
# PLOT 5: DIVERGING BAR
# ═══════════════════════════════════════════
print("Plot 5: Diverging bar...")
CAP = 20.0
all_zones = zone_pivot.copy().sort_values("pct_change")
all_zones["pct_change_display"] = all_zones["pct_change"].clip(upper=CAP)
all_zones["is_outlier"] = all_zones["pct_change"] > CAP
fig, ax = plt.subplots(figsize=(13, max(10, len(all_zones) * 0.22)))
fig.patch.set_facecolor(STYLE['bg'])
bar_colors = [
    '#adb5bd' if r["is_outlier"] else (STYLE['neg'] if r["pct_change_display"] < 0 else STYLE['pos'])
    for _, r in all_zones.iterrows()
]
bars = ax.barh(all_zones["Zone"], all_zones["pct_change_display"],
               color=bar_colors, edgecolor='white', linewidth=0.4, height=0.7)
for bar, (_, row) in zip(bars, all_zones.iterrows()):
    val      = row["pct_change_display"]
    true_val = row["pct_change"]
    if abs(val) > 1:
        label = f"{true_val:.1f}% →" if row["is_outlier"] else f"{val:.1f}%"
        ax.text(val - 0.2 if val < 0 else val + 0.2, bar.get_y() + bar.get_height()/2,
                label, va='center', ha='right' if val < 0 else 'left', fontsize=7.5,
                color='white' if abs(val) > 4 else STYLE['line'], fontweight='bold')
ax.axvline(0, color=STYLE['line'], linewidth=1)
ax.set_xlim(-16, CAP + 3)
ax.set_xlabel("% Change in Monthly Avg Trips\n(Normalized: Jan–Aug 2024 vs Jan–Aug 2025)", fontsize=10)
ax.set_title("Every Major CRZ Zone Lost Ride-Hail Volume After Congestion Pricing\n"
             "Monthly Average Trip Volume Before vs After Jan 5, 2025", fontsize=13, fontweight='bold')
outliers = all_zones[all_zones["is_outlier"]]
if len(outliers):
    outlier_names = ", ".join(outliers["Zone"].tolist())
    ax.text(0.01, 0.995,
            f"* Bars capped at +{CAP:.0f}% for readability. Actual values — {outlier_names}.",
            transform=ax.transAxes, fontsize=7.5, va='top', color=STYLE['neutral'],
            bbox=dict(boxstyle='round,pad=0.3', facecolor='white', alpha=0.8))
ax.legend(handles=[
    mpatches.Patch(color=STYLE['neg'],  label='Declined'),
    mpatches.Patch(color=STYLE['pos'],  label='Increased'),
    mpatches.Patch(color='#adb5bd',     label=f'Capped at +{CAP:.0f}%'),
], fontsize=8.5, loc='lower right')
ax.grid(axis='x', alpha=0.3)
ax.set_axisbelow(True)
plt.tight_layout()
save_plot("05_diverging_bar_zones.png")

# ═══════════════════════════════════════════
# PLOT 6: MODAL SHIFT ADOPTION CURVE
# ═══════════════════════════════════════════
print("Plot 6: Modal shift adoption curve...")
fig, ax = plt.subplots(figsize=(15, 7))
fig.patch.set_facecolor(STYLE['bg'])
pre_modal  = modal[modal["period"] <  pd.Timestamp("2025-01-05")]
post_modal = modal[modal["period"] >= pd.Timestamp("2025-01-05")]
ax.fill_between(pre_modal["period"],  pre_modal["avg_modal_shift"],  alpha=0.15, color=STYLE['noncrz'])
ax.fill_between(post_modal["period"], post_modal["avg_modal_shift"], alpha=0.20, color=STYLE['subway'])
ax.plot(pre_modal["period"],  pre_modal["avg_modal_shift"], color=STYLE['noncrz'],
        linewidth=2.5, marker='o', markersize=6, label="Before pricing")
ax.plot(post_modal["period"], post_modal["avg_modal_shift"], color=STYLE['subway'],
        linewidth=2.5, marker='o', markersize=6, label="After pricing")
ax.axvline(pd.Timestamp("2025-01-05"), color=STYLE['line'], linestyle='--', linewidth=2)
baseline = pre_modal["avg_modal_shift"].mean()
ax.axhline(baseline, color=STYLE['noncrz'], linestyle=':', linewidth=1.5, alpha=0.7,
           label=f"2024 avg baseline ({baseline:.2f})")
ax.set_xlabel("Month", fontsize=11)
ax.set_ylabel("Modal Shift Index (Subway Riders per Ride-Hail Trip)", fontsize=11)
ax.set_title("Riders Gradually Switched from Uber/Lyft to Subway After Pricing\n"
             "Modal Shift Index = Subway Ridership ÷ Ride-Hail Trips per Zone-Hour",
             fontsize=13, fontweight='bold')
ax.legend(fontsize=10)
plt.tight_layout()
save_plot("06_modal_shift_adoption.png")

# ═══════════════════════════════════════════
# PLOT 7: BOROUGH BUBBLE
# ═══════════════════════════════════════════
print("Plot 7: Borough bubble chart...")
bsummary = borough_sum.pivot_table(
    index="tlc_borough", columns="pre_post_flag", values=["monthly_avg_trips","avg_fare"]
).reset_index()
bsummary.columns = ['_'.join(filter(None, c)) for c in bsummary.columns]
borough_col = [c for c in bsummary.columns if 'borough' in c.lower()]
if borough_col:
    bsummary = bsummary.rename(columns={borough_col[0]: "borough"})
bsummary = bsummary[bsummary["borough"].isin(
    ["Manhattan","Brooklyn","Queens","Bronx","Staten Island"]
)].copy()
needed = ["monthly_avg_trips_pre","monthly_avg_trips_post","avg_fare_pre","avg_fare_post"]
if all(c in bsummary.columns for c in needed):
    bsummary["trip_change_pct"] = (
        (bsummary["monthly_avg_trips_post"] - bsummary["monthly_avg_trips_pre"])
        / bsummary["monthly_avg_trips_pre"] * 100
    ).round(2)
    bsummary["fare_change"] = (bsummary["avg_fare_post"] - bsummary["avg_fare_pre"]).round(2)
    fig, ax = plt.subplots(figsize=(12, 8))
    fig.patch.set_facecolor(STYLE['bg'])
    for _, row in bsummary.iterrows():
        color = borough_colors.get(row["borough"], "#888")
        size  = max((row["monthly_avg_trips_post"] / 500) ** 0.8, 200)
        ax.scatter(row["trip_change_pct"], row["fare_change"], s=size, color=color,
                   alpha=0.75, edgecolors='white', linewidth=1.5, zorder=5)
        ax.annotate(
            f"{row['borough']}\n{row['trip_change_pct']:+.1f}% trips\n${row['fare_change']:+.2f} fare",
            xy=(row["trip_change_pct"], row["fare_change"]),
            xytext=(row["trip_change_pct"] + 0.15, row["fare_change"] + 0.03),
            fontsize=9, fontweight='bold', color=borough_colors.get(row["borough"], "#333")
        )
    ax.axhline(0, color=STYLE['line'], linewidth=0.8, alpha=0.5)
    ax.axvline(0, color=STYLE['line'], linewidth=0.8, alpha=0.5)
    ax.set_xlabel("% Change in Monthly Avg Ride-Hail Trips", fontsize=11)
    ax.set_ylabel("Change in Average Fare ($)", fontsize=11)
    ax.set_title("Which Boroughs Were Hit Hardest by Congestion Pricing?\n"
                 "Bubble Size = Post-Pricing Trip Volume", fontsize=13, fontweight='bold')
    plt.tight_layout()
    save_plot("07_borough_bubble.png")
else:
    print(f"    Skipped — columns found: {bsummary.columns.tolist()}")

# ═══════════════════════════════════════════
# PLOT 8: MOBILITY GAP LOLLIPOP
# ═══════════════════════════════════════════
print("Plot 8: Mobility gap lollipop...")
fig, ax = plt.subplots(figsize=(13, 8))
fig.patch.set_facecolor(STYLE['bg'])
gap_sorted = gap.sort_values("gap_pct", ascending=True)
y_pos = range(len(gap_sorted))
ax.hlines(y_pos, 0, gap_sorted["gap_pct"], color=STYLE['crz'], linewidth=2, alpha=0.6)
ax.scatter(gap_sorted["gap_pct"], y_pos, color=STYLE['crz'], s=120,
           zorder=5, edgecolors='white', linewidth=1.5)
for yp, (_, row) in zip(y_pos, gap_sorted.iterrows()):
    ax.text(row["gap_pct"] + 0.3, yp, f"{row['gap_pct']:.1f}%",
            va='center', fontsize=9, fontweight='bold', color=STYLE['crz'])
ax.set_yticks(list(y_pos))
ax.set_yticklabels(gap_sorted["Zone"], fontsize=9)
ax.set_xlabel("Mobility Gap Score (%)\n= % of Hours with Ride-Hail Drop but No Subway Coverage",
              fontsize=10)
ax.set_title("Where Did Congestion Pricing Leave Residents Stranded?\n"
             "Zones Where Ride-Hail Dropped But Subway Didn't Pick Up the Slack",
             fontsize=13, fontweight='bold')
ax.grid(axis='x', alpha=0.3)
plt.tight_layout()
save_plot("08_mobility_gap_lollipop.png")

print(f"\nAll 8 plots saved to {OUTPUT}/plots/")
spark.stop()