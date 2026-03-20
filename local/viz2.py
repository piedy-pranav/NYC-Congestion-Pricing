from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType
import pandas as pd
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import matplotlib.patches as mpatches
import warnings
warnings.filterwarnings('ignore')

spark = SparkSession.builder \
    .appName("nyc_viz_fix") \
    .master("local[*]") \
    .config("spark.driver.memory", "8g") \
    .config("spark.sql.shuffle.partitions", "8") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

import os
os.makedirs("data/output_local/plots", exist_ok=True)

lookup = pd.read_csv("data/raw/lookup/taxi_zone_lookup.csv")
fact   = spark.read.parquet("data/processed_local/fact_hourly_mobility")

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

print("Pulling data...")

# ── Zone-level normalized pct change ─────────────────────────
zone_monthly = fact.filter(F.col("in_crz") == True) \
    .groupBy("PULocationID","pre_post_flag") \
    .agg(F.sum("trip_count").alias("total_trips")) \
    .withColumn("monthly_avg_trips",
        F.when(F.col("pre_post_flag") == "pre",
               F.col("total_trips") / PRE_MONTHS)
         .otherwise(F.col("total_trips") / POST_MONTHS)
    ).toPandas()

zone_pivot = zone_monthly.pivot(
    index="PULocationID", columns="pre_post_flag", values="monthly_avg_trips"
).reset_index().dropna()
zone_pivot["pct_change"] = (
    (zone_pivot["post"] - zone_pivot["pre"]) / zone_pivot["pre"] * 100
).round(2)
zone_pivot = zone_pivot.merge(
    lookup[["LocationID","Zone","Borough"]],
    left_on="PULocationID", right_on="LocationID", how="left"
).dropna(subset=["Zone"])

# ── Zone subway change ────────────────────────────────────────
zone_subway = fact.filter(
    (F.col("in_crz") == True) &
    (F.col("subway_ridership").isNotNull())
).groupBy("PULocationID","pre_post_flag") \
    .agg(F.sum("subway_ridership").alias("total_subway")) \
    .withColumn("monthly_avg",
        F.when(F.col("pre_post_flag") == "pre",
               F.col("total_subway") / PRE_MONTHS)
         .otherwise(F.col("total_subway") / POST_MONTHS)
    ).toPandas()

subway_pivot = zone_subway.pivot(
    index="PULocationID", columns="pre_post_flag", values="monthly_avg"
).reset_index().dropna()
subway_pivot["subway_pct_change"] = (
    (subway_pivot["post"] - subway_pivot["pre"]) / subway_pivot["pre"] * 100
).round(2)

scatter_df = zone_pivot[["PULocationID","pct_change","Zone","pre","post"]].merge(
    subway_pivot[["PULocationID","subway_pct_change"]],
    on="PULocationID", how="inner"
).merge(
    lookup[["LocationID","Borough"]],
    left_on="PULocationID", right_on="LocationID", how="left"
)

# ── Hourly profile for Manhattan CRZ ─────────────────────────
lookup_spark = spark.createDataFrame(
    lookup[["LocationID","Borough"]].rename(
        columns={"LocationID":"PULocationID","Borough":"tlc_borough"}
    )
)
fact_with_borough = fact.join(F.broadcast(lookup_spark), on="PULocationID", how="left")

hourly_manhattan = fact_with_borough.filter(
    (F.col("in_crz") == True) &
    (F.col("tlc_borough") == "Manhattan")
).groupBy("hour","pre_post_flag","is_rush_hour") \
    .agg(F.avg("trip_count").alias("avg_trips")) \
    .toPandas()

hourly_daytype = fact_with_borough.filter(
    (F.col("in_crz") == True) &
    (F.col("tlc_borough") == "Manhattan")
).withColumn("is_weekend",
    F.col("day_of_week").isin([1, 7])
).groupBy("hour","pre_post_flag","is_weekend") \
    .agg(F.avg("trip_count").alias("avg_trips")) \
    .toPandas()

print("Data pulled. Generating fixed plots...")

# ═══════════════════════════════════════════════════════════════
# PLOT 3 FIX: Scatter — bubble size = trip volume, annotate clusters
# Drop borough color since all zones are Manhattan
# Show zone-level trip volume (pre) as bubble size for context
# ═══════════════════════════════════════════════════════════════
print("Plot 3: Scatter zone impact (fixed)...")

fig, ax = plt.subplots(figsize=(14, 9))
fig.patch.set_facecolor(STYLE['bg'])
ax.set_facecolor(STYLE['bg'])

# Bubble size = pre-pricing monthly avg trips (shows zone importance)
sizes = ((scatter_df["pre"] / scatter_df["pre"].max()) * 300 + 30).clip(lower=30)

sc = ax.scatter(
    scatter_df["pct_change"],
    scatter_df["subway_pct_change"],
    s=sizes,
    color=STYLE['crz'],
    alpha=0.65,
    edgecolors='white',
    linewidth=0.8,
    zorder=5
)

ax.axhline(0, color=STYLE['line'], linewidth=0.8, linestyle='-', alpha=0.4)
ax.axvline(0, color=STYLE['line'], linewidth=0.8, linestyle='-', alpha=0.4)

# Shade quadrants
xlim = (-14, 2)
ylim = (-7, 18)
ax.set_xlim(xlim)
ax.set_ylim(ylim)

ax.axhspan(0, ylim[1], xmin=0, xmax=(0 - xlim[0])/(xlim[1]-xlim[0]),
           alpha=0.04, color=STYLE['subway'], zorder=0)

# Quadrant labels
ax.text(0.02, 0.98,
        "✓  Ride-hail drops, subway gains\n    Policy is working — modal shift occurred",
        transform=ax.transAxes, fontsize=9, va='top',
        color=STYLE['subway'], fontweight='bold',
        bbox=dict(boxstyle='round,pad=0.4', facecolor='#e8f8f5', alpha=0.85))

ax.text(0.60, 0.04,
        "✗  Both modes drop\n    Mobility desert — no substitute available",
        transform=ax.transAxes, fontsize=9, va='bottom',
        color=STYLE['crz'], fontweight='bold',
        bbox=dict(boxstyle='round,pad=0.4', facecolor='#fde8ea', alpha=0.85))

# Label zones with largest ride-hail drop
top_drop = scatter_df.nsmallest(6, "pct_change")
for _, row in top_drop.iterrows():
    ax.annotate(
        row["Zone"],
        xy=(row["pct_change"], row["subway_pct_change"]),
        xytext=(row["pct_change"] + 0.3, row["subway_pct_change"] + 0.6),
        fontsize=8, color=STYLE['line'],
        arrowprops=dict(arrowstyle="-", color="#aaa", lw=0.8)
    )

# Label zones where subway also dropped (mobility gap in scatter)
both_drop = scatter_df[scatter_df["subway_pct_change"] < -1].nsmallest(3, "subway_pct_change")
for _, row in both_drop.iterrows():
    ax.annotate(
        f"{row['Zone']} ⚠",
        xy=(row["pct_change"], row["subway_pct_change"]),
        xytext=(row["pct_change"] - 0.5, row["subway_pct_change"] - 0.8),
        fontsize=8, color=STYLE['crz'], fontweight='bold',
        arrowprops=dict(arrowstyle="-", color=STYLE['crz'], lw=0.8)
    )

# Bubble size legend
for size_val, label in [(50, "Low volume"), (150, "Med volume"), (300, "High volume")]:
    ax.scatter([], [], s=size_val, color=STYLE['crz'], alpha=0.5,
               label=label, edgecolors='white')
ax.legend(title="Zone trip volume (pre-pricing)", fontsize=8,
          title_fontsize=8, loc='upper right', framealpha=0.85)

ax.set_xlabel("% Change in Monthly Ride-Hail Trips (Pre → Post Pricing)", fontsize=11)
ax.set_ylabel("% Change in Monthly Subway Ridership (Pre → Post Pricing)", fontsize=11)
ax.set_title(
    "Did Subway Absorb the Displaced Ride-Hail Trips?\n"
    "Each bubble = one Manhattan CRZ zone | Bubble size = pre-pricing trip volume",
    fontsize=13, fontweight='bold'
)

# Footnote explaining why only Manhattan
ax.text(0.01, 0.01,
        "Note: Only zones with MTA station coverage shown (~Manhattan CRZ).\n"
        "Subway ridership data unavailable for non-Manhattan CRZ zones.",
        transform=ax.transAxes, fontsize=7.5, color=STYLE['neutral'], va='bottom')

plt.tight_layout()
plt.savefig("data/output_local/plots/03_scatter_zone_impact.png", dpi=150, bbox_inches='tight')
plt.close()
print("    done")

# ═══════════════════════════════════════════════════════════════
# PLOT 4 FIX: Small multiples — 4 meaningful Manhattan panels
# Panel 1: Overall hourly pre vs post
# Panel 2: Rush vs off-peak pre vs post
# Panel 3: Weekday vs weekend pre vs post
# Panel 4: Hourly difference curve (post - pre) — where exactly did trips go
# ═══════════════════════════════════════════════════════════════
print("Plot 4: Small multiples hourly (fixed)...")

fig, axes = plt.subplots(2, 2, figsize=(16, 11))
fig.patch.set_facecolor(STYLE['bg'])
axes = axes.flatten()

# ── Panel 1: Overall hourly pre vs post ──────────────────────
ax = axes[0]
ax.set_facecolor(STYLE['bg'])
overall = fact_with_borough.filter(
    (F.col("in_crz") == True) &
    (F.col("tlc_borough") == "Manhattan")
).groupBy("hour","pre_post_flag") \
    .agg(F.avg("trip_count").alias("avg_trips")) \
    .toPandas()

pre  = overall[overall["pre_post_flag"] == "pre"].sort_values("hour")
post = overall[overall["pre_post_flag"] == "post"].sort_values("hour")

ax.fill_between(pre["hour"],  pre["avg_trips"],  alpha=0.15, color=STYLE['noncrz'])
ax.fill_between(post["hour"], post["avg_trips"], alpha=0.15, color=STYLE['crz'])
ax.plot(pre["hour"],  pre["avg_trips"],  color=STYLE['noncrz'], linewidth=2.5,
        label="Before pricing (2024)")
ax.plot(post["hour"], post["avg_trips"], color=STYLE['crz'],    linewidth=2.5,
        label="After pricing (2025)")
for rush in [(7,10),(17,20)]:
    ax.axvspan(rush[0], rush[1], alpha=0.08, color='orange')
peak_drop = (post["avg_trips"].max() - pre["avg_trips"].max()) / pre["avg_trips"].max() * 100
ax.text(0.97, 0.95, f"Peak drop: {peak_drop:+.1f}%",
        transform=ax.transAxes, ha='right', va='top', fontsize=9,
        color=STYLE['crz'], fontweight='bold',
        bbox=dict(boxstyle='round,pad=0.3', facecolor='#fde8ea', alpha=0.85))
ax.set_title("Overall: Before vs After Pricing", fontsize=11, fontweight='bold')
ax.set_ylabel("Avg Trips per Zone-Hour")
ax.set_xticks(range(0, 24, 3))
ax.set_xticklabels([f"{h:02d}:00" for h in range(0, 24, 3)], rotation=25, fontsize=8)
ax.legend(fontsize=8)

# ── Panel 2: Rush hour vs off-peak ───────────────────────────
ax = axes[1]
ax.set_facecolor(STYLE['bg'])

rush_pre  = hourly_manhattan[(hourly_manhattan["pre_post_flag"]=="pre")  & (hourly_manhattan["is_rush_hour"]==True)].sort_values("hour")
rush_post = hourly_manhattan[(hourly_manhattan["pre_post_flag"]=="post") & (hourly_manhattan["is_rush_hour"]==True)].sort_values("hour")
offp_pre  = hourly_manhattan[(hourly_manhattan["pre_post_flag"]=="pre")  & (hourly_manhattan["is_rush_hour"]==False)].sort_values("hour")
offp_post = hourly_manhattan[(hourly_manhattan["pre_post_flag"]=="post") & (hourly_manhattan["is_rush_hour"]==False)].sort_values("hour")

if len(rush_pre) and len(rush_post):
    ax.plot(rush_pre["hour"],  rush_pre["avg_trips"],  color='#f4a261', linewidth=2.5, linestyle='--', label="Rush — before")
    ax.plot(rush_post["hour"], rush_post["avg_trips"], color='#f4a261', linewidth=2.5, label="Rush — after")
if len(offp_pre) and len(offp_post):
    ax.plot(offp_pre["hour"],  offp_pre["avg_trips"],  color=STYLE['noncrz'], linewidth=2, linestyle='--', label="Off-peak — before")
    ax.plot(offp_post["hour"], offp_post["avg_trips"], color=STYLE['noncrz'], linewidth=2, label="Off-peak — after")

for rush in [(7,10),(17,20)]:
    ax.axvspan(rush[0], rush[1], alpha=0.08, color='orange')
ax.set_title("Rush Hour vs Off-Peak Impact", fontsize=11, fontweight='bold')
ax.set_ylabel("Avg Trips per Zone-Hour")
ax.set_xticks(range(0, 24, 3))
ax.set_xticklabels([f"{h:02d}:00" for h in range(0, 24, 3)], rotation=25, fontsize=8)
ax.legend(fontsize=7.5, ncol=2)

# ── Panel 3: Weekday vs weekend ──────────────────────────────
ax = axes[2]
ax.set_facecolor(STYLE['bg'])

wd_pre  = hourly_daytype[(hourly_daytype["pre_post_flag"]=="pre")  & (hourly_daytype["is_weekend"]==False)].sort_values("hour")
wd_post = hourly_daytype[(hourly_daytype["pre_post_flag"]=="post") & (hourly_daytype["is_weekend"]==False)].sort_values("hour")
we_pre  = hourly_daytype[(hourly_daytype["pre_post_flag"]=="pre")  & (hourly_daytype["is_weekend"]==True)].sort_values("hour")
we_post = hourly_daytype[(hourly_daytype["pre_post_flag"]=="post") & (hourly_daytype["is_weekend"]==True)].sort_values("hour")

if len(wd_pre) and len(wd_post):
    ax.plot(wd_pre["hour"],  wd_pre["avg_trips"],  color=STYLE['noncrz'], linewidth=2.5, linestyle='--', label="Weekday — before")
    ax.plot(wd_post["hour"], wd_post["avg_trips"], color=STYLE['noncrz'], linewidth=2.5, label="Weekday — after")
if len(we_pre) and len(we_post):
    ax.plot(we_pre["hour"],  we_pre["avg_trips"],  color=STYLE['subway'], linewidth=2, linestyle='--', label="Weekend — before")
    ax.plot(we_post["hour"], we_post["avg_trips"], color=STYLE['subway'], linewidth=2, label="Weekend — after")

ax.set_title("Weekday vs Weekend Impact", fontsize=11, fontweight='bold')
ax.set_ylabel("Avg Trips per Zone-Hour")
ax.set_xticks(range(0, 24, 3))
ax.set_xticklabels([f"{h:02d}:00" for h in range(0, 24, 3)], rotation=25, fontsize=8)
ax.legend(fontsize=7.5, ncol=2)

# ── Panel 4: Hourly difference curve ─────────────────────────
ax = axes[3]
ax.set_facecolor(STYLE['bg'])

pre_h  = overall[overall["pre_post_flag"]=="pre"].sort_values("hour").set_index("hour")["avg_trips"]
post_h = overall[overall["pre_post_flag"]=="post"].sort_values("hour").set_index("hour")["avg_trips"]
diff   = (post_h - pre_h).reset_index()
diff.columns = ["hour","diff"]

colors_diff = [STYLE['neg'] if d < 0 else STYLE['pos'] for d in diff["diff"]]
ax.bar(diff["hour"], diff["diff"], color=colors_diff, width=0.8, alpha=0.85)
ax.axhline(0, color=STYLE['line'], linewidth=1)

for rush in [(7,10),(17,20)]:
    ax.axvspan(rush[0], rush[1], alpha=0.08, color='orange')

# Annotate worst hour
worst = diff.loc[diff["diff"].idxmin()]
ax.annotate(f"Biggest drop\n{int(worst['hour']):02d}:00 ({worst['diff']:+.1f} trips)",
            xy=(worst["hour"], worst["diff"]),
            xytext=(worst["hour"] + 2, worst["diff"] - 3),
            arrowprops=dict(arrowstyle="->", color=STYLE['crz'], lw=1.2),
            fontsize=8.5, color=STYLE['crz'], fontweight='bold')

ax.set_title("Where Did Trips Disappear? (Post − Before, per Hour)", fontsize=11, fontweight='bold')
ax.set_ylabel("Change in Avg Trips per Zone-Hour")
ax.set_xlabel("Hour of Day")
ax.set_xticks(range(0, 24, 3))
ax.set_xticklabels([f"{h:02d}:00" for h in range(0, 24, 3)], rotation=25, fontsize=8)

red_p   = mpatches.Patch(color=STYLE['neg'], label='Fewer trips after pricing')
green_p = mpatches.Patch(color=STYLE['pos'], label='More trips after pricing')
ax.legend(handles=[red_p, green_p], fontsize=8)

fig.suptitle(
    "How Congestion Pricing Reshaped Ride-Hail Demand Hour by Hour\n"
    "Manhattan CRZ Zones | Orange = Rush Hours",
    fontsize=13, fontweight='bold', y=1.01
)
plt.tight_layout()
plt.savefig("data/output_local/plots/04_small_multiples_hourly.png", dpi=150, bbox_inches='tight')
plt.close()
print("    done")

# ═══════════════════════════════════════════════════════════════
# PLOT 5 FIX: Diverging bar — cap outliers, annotate them separately
# ═══════════════════════════════════════════════════════════════
print("Plot 5: Diverging bar normalized (fixed)...")

CAP = 20.0
all_zones = zone_pivot.copy().sort_values("pct_change")

# Flag outliers before capping
outliers  = all_zones[all_zones["pct_change"] > CAP].copy()
normal    = all_zones[all_zones["pct_change"] <= CAP].copy()
capped    = all_zones.copy()
capped["pct_change_display"] = capped["pct_change"].clip(upper=CAP)
capped["is_outlier"] = capped["pct_change"] > CAP

fig, ax = plt.subplots(figsize=(13, max(10, len(capped) * 0.22)))
fig.patch.set_facecolor(STYLE['bg'])
ax.set_facecolor(STYLE['bg'])

bar_colors = []
for _, row in capped.iterrows():
    if row["is_outlier"]:
        bar_colors.append('#adb5bd')
    elif row["pct_change_display"] < 0:
        bar_colors.append(STYLE['neg'])
    else:
        bar_colors.append(STYLE['pos'])

bars = ax.barh(
    capped["Zone"], capped["pct_change_display"],
    color=bar_colors, edgecolor='white', linewidth=0.4, height=0.7
)

for bar, (_, row) in zip(bars, capped.iterrows()):
    val = row["pct_change_display"]
    true_val = row["pct_change"]
    if abs(val) > 1:
        label = f"{true_val:.1f}% →" if row["is_outlier"] else f"{val:.1f}%"
        ax.text(val - 0.2 if val < 0 else val + 0.2,
                bar.get_y() + bar.get_height()/2,
                label, va='center',
                ha='right' if val < 0 else 'left',
                fontsize=7.5,
                color='white' if abs(val) > 4 else STYLE['line'],
                fontweight='bold')

ax.axvline(0, color=STYLE['line'], linewidth=1)
ax.set_xlim(-16, CAP + 3)
ax.set_xlabel(
    "% Change in Monthly Avg Trips\n(Normalized: Pre = 8 months avg, Post = 8 months avg)",
    fontsize=10
)
ax.set_title(
    "Every Major CRZ Zone Lost Ride-Hail Volume After Congestion Pricing\n"
    "Monthly Average Trip Volume Before vs After Jan 5, 2025",
    fontsize=13, fontweight='bold'
)

red_patch  = mpatches.Patch(color=STYLE['neg'],  label='Trip volume declined')
teal_patch = mpatches.Patch(color=STYLE['pos'],  label='Trip volume increased')
grey_patch = mpatches.Patch(color='#adb5bd',     label=f'Capped at +{CAP:.0f}% (very low base volume, ±noisy)')
ax.legend(handles=[red_patch, teal_patch, grey_patch], fontsize=8.5, loc='lower right')

if len(outliers):
    outlier_names = ", ".join(outliers["Zone"].tolist())
    ax.text(0.01, 0.995,
            f"* Bars capped at +{CAP:.0f}% for readability. Actual values — {outlier_names}.\n"
            f"  These zones have very low base trip counts; small absolute changes inflate % figures.",
            transform=ax.transAxes, fontsize=7.5, va='top', color=STYLE['neutral'],
            bbox=dict(boxstyle='round,pad=0.3', facecolor='white', alpha=0.8))

ax.grid(axis='x', alpha=0.3)
ax.set_axisbelow(True)
plt.tight_layout()
plt.savefig("data/output_local/plots/05_diverging_bar_zones.png", dpi=150, bbox_inches='tight')
plt.close()
print("    done")

print("\nPlots 3, 4, 5 saved to data/output_local/plots/")
spark.stop()