from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, DoubleType
import pandas as pd
import numpy as np
import geopandas as gpd
from shapely.geometry import Point
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import matplotlib.patches as mpatches
from scipy import stats
from scipy.optimize import curve_fit
import statsmodels.formula.api as smf
import warnings
warnings.filterwarnings('ignore')

spark = SparkSession.builder \
    .appName("nyc_extended") \
    .master("local[*]") \
    .config("spark.driver.memory", "10g") \
    .config("spark.sql.shuffle.partitions", "16") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

import os
os.makedirs("data/output/plots", exist_ok=True)
os.makedirs("data/output/tables", exist_ok=True)

lookup  = pd.read_csv("data/raw/lookup/taxi_zone_lookup.csv")
fact    = spark.read.parquet("data/processed/fact_hourly_mobility")
hvfhv   = spark.read.parquet("data/processed/hvfhv_agg_full")

STYLE = {
    'crz':     '#e63946',
    'noncrz':  '#457b9d',
    'subway':  '#2a9d8f',
    'uber':    '#1d3557',
    'lyft':    '#e63946',
    'neutral': '#6c757d',
    'bg':      '#f8f9fa',
    'line':    '#2b2d42',
    'pos':     '#2a9d8f',
    'neg':     '#e63946',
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

print("=" * 60)
print("EXTENDED ANALYSIS PIPELINE")
print("=" * 60)

# ═══════════════════════════════════════════════════════════════
# 1. DIFFERENCE-IN-DIFFERENCES (DiD)
#    Treatment: CRZ zones  |  Control: Non-CRZ zones
#    Matched on same calendar months (Jan-Aug 2024 vs Jan-Aug 2025)
#    Outcome: monthly avg trip count per zone
# ═══════════════════════════════════════════════════════════════
print("\n[1/6] Difference-in-Differences...")

# Restrict to Jan-Aug in both years to eliminate seasonality
did_raw = fact.filter(
    F.col("month").between(1, 8)
).groupBy("year","month","in_crz","PULocationID") \
    .agg(F.sum("trip_count").alias("trips")) \
    .withColumn("post",   F.when(F.col("year") == 2025, 1).otherwise(0)) \
    .withColumn("treated", F.col("in_crz").cast(IntegerType())) \
    .toPandas()

did_raw["log_trips"] = np.log1p(did_raw["trips"])
did_raw["period_label"] = did_raw.apply(
    lambda r: f"{'2025' if r['post']==1 else '2024'}-{r['month']:02d}", axis=1
)

# OLS DiD: log_trips ~ post + treated + post:treated + month FE
did_raw["month_fe"] = did_raw["month"].astype(str)
model = smf.ols(
    "log_trips ~ post + treated + post:treated + C(month_fe)",
    data=did_raw
).fit(cov_type='HC3')  # heteroskedasticity-robust SEs

did_coef      = model.params.get("post:treated", np.nan)
did_se        = model.bse.get("post:treated", np.nan)
did_pval      = model.pvalues.get("post:treated", np.nan)
did_effect_pct = (np.expm1(did_coef)) * 100

print(f"    DiD coefficient (log scale): {did_coef:.4f}")
print(f"    Treatment effect: {did_effect_pct:.2f}%")
print(f"    SE: {did_se:.4f}  |  p-value: {did_pval:.4f}")

# Monthly trend for parallel trends visual
monthly_trend = did_raw.groupby(["year","month","in_crz"])["trips"].mean().reset_index()
monthly_trend["period"] = pd.to_datetime(
    monthly_trend["year"].astype(str) + "-" +
    monthly_trend["month"].astype(str).str.zfill(2)
)

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(16, 7))
fig.patch.set_facecolor(STYLE['bg'])

# Left: parallel trends check (Jan-Aug only)
for in_crz, label, color, ls in [
    (True,  "CRZ (Treatment)",     STYLE['crz'],    '-'),
    (False, "Non-CRZ (Control)",   STYLE['noncrz'], '-'),
]:
    for year, alpha, lw in [(2024, 0.6, 1.8), (2025, 1.0, 2.5)]:
        s = monthly_trend[(monthly_trend["in_crz"]==in_crz) & (monthly_trend["year"]==year)]
        ax1.plot(s["month"], s["trips"]/1e3,
                 color=color, linewidth=lw, alpha=alpha, linestyle=ls,
                 marker='o', markersize=5,
                 label=f"{label} {'2025' if year==2025 else '2024'}")

ax1.axvline(1.0, color=STYLE['line'], linestyle=':', alpha=0.4)
ax1.set_xlabel("Month (Jan=1 … Aug=8)", fontsize=10)
ax1.set_ylabel("Avg Trips per Zone (thousands)", fontsize=10)
ax1.set_title("Parallel Trends Check\nJan–Aug 2024 vs 2025", fontsize=11, fontweight='bold')
ax1.legend(fontsize=8, ncol=2)

# Right: DiD estimate with CI
categories = ["Pre-period\n(Jan–Aug 2024)", "Post-period\n(Jan–Aug 2025)"]
crz_means    = [did_raw[(did_raw["treated"]==1)&(did_raw["post"]==0)]["trips"].mean(),
                did_raw[(did_raw["treated"]==1)&(did_raw["post"]==1)]["trips"].mean()]
noncrz_means = [did_raw[(did_raw["treated"]==0)&(did_raw["post"]==0)]["trips"].mean(),
                did_raw[(did_raw["treated"]==0)&(did_raw["post"]==1)]["trips"].mean()]

x = np.array([0, 1])
ax2.plot(x, crz_means,    color=STYLE['crz'],    linewidth=2.5, marker='o', markersize=9,
         label="CRZ zones (treated)")
ax2.plot(x, noncrz_means, color=STYLE['noncrz'], linewidth=2.5, marker='o', markersize=9,
         label="Non-CRZ zones (control)")

# Counterfactual line
cf_slope = noncrz_means[1] - noncrz_means[0]
cf_crz_post = crz_means[0] + cf_slope
ax2.plot([0, 1], [crz_means[0], cf_crz_post],
         color=STYLE['crz'], linewidth=1.5, linestyle='--', alpha=0.5,
         label="CRZ counterfactual (no pricing)")

# DiD arrow
ax2.annotate('',
    xy=(1, crz_means[1]), xytext=(1, cf_crz_post),
    arrowprops=dict(arrowstyle='<->', color='black', lw=2))
ax2.text(1.02, (crz_means[1] + cf_crz_post)/2,
         f"DiD effect\n{did_effect_pct:+.1f}%\n(p={did_pval:.3f})",
         fontsize=9, fontweight='bold', color='black', va='center')

ax2.set_xticks([0, 1])
ax2.set_xticklabels(categories, fontsize=10)
ax2.set_ylabel("Avg Trips per Zone-Month", fontsize=10)
ax2.set_title("Difference-in-Differences Estimate\nCausal Effect of Congestion Pricing",
              fontsize=11, fontweight='bold')
ax2.legend(fontsize=9)

fig.suptitle(
    "Difference-in-Differences: Congestion Pricing Causally Reduced CRZ Ride-Hail Demand\n"
    f"Treatment effect: {did_effect_pct:+.1f}% (SE={did_se:.3f}, p={did_pval:.4f}) | HC3 robust SEs | Month fixed effects",
    fontsize=13, fontweight='bold', y=1.01
)
plt.tight_layout()
plt.savefig("data/output/plots/09_did_causal.png", dpi=150, bbox_inches='tight')
plt.close()

# Save DiD table
did_summary = pd.DataFrame({
    "Metric": ["DiD coefficient (log scale)", "Treatment effect (%)", "Std Error", "p-value",
               "R-squared", "N observations"],
    "Value":  [f"{did_coef:.4f}", f"{did_effect_pct:.2f}%", f"{did_se:.4f}",
               f"{did_pval:.4f}", f"{model.rsquared:.4f}", str(len(did_raw))]
})
did_summary.to_csv("data/output/tables/did_results.csv", index=False)
print(f"    DiD complete. Treatment effect: {did_effect_pct:.2f}%")

# ═══════════════════════════════════════════════════════════════
# 2. PLATFORM ASYMMETRY: Uber vs Lyft
# ═══════════════════════════════════════════════════════════════
print("\n[2/6] Platform asymmetry (Uber vs Lyft)...")

platform = hvfhv.groupBy("pre_post_flag","in_crz") \
    .agg(
        F.sum("uber_trips").alias("uber_trips"),
        F.sum("lyft_trips").alias("lyft_trips"),
        F.sum("trip_count").alias("total_trips"),
        F.avg("avg_fare").alias("avg_fare"),
        F.avg("avg_driver_pay").alias("avg_driver_pay"),
        F.avg("avg_cbd_congestion_fee").alias("avg_fee"),
    ) \
    .withColumn("uber_share", F.col("uber_trips") / F.col("total_trips") * 100) \
    .withColumn("lyft_share", F.col("lyft_trips") / F.col("total_trips") * 100) \
    .withColumn("platform_take",
        F.round((F.col("avg_fare") - F.col("avg_driver_pay")) / F.col("avg_fare") * 100, 2)
    ).toPandas()

# Monthly platform share trend
platform_monthly = hvfhv.filter(F.col("in_crz") == True) \
    .groupBy("year","month","pre_post_flag") \
    .agg(
        F.sum("uber_trips").alias("uber"),
        F.sum("lyft_trips").alias("lyft"),
        F.sum("trip_count").alias("total"),
        F.avg("avg_fare").alias("fare"),
        F.avg("avg_driver_pay").alias("driver_pay"),
    ) \
    .withColumn("uber_share", F.col("uber") / F.col("total") * 100) \
    .withColumn("lyft_share", F.col("lyft") / F.col("total") * 100) \
    .withColumn("take_rate",
        F.round((F.col("fare") - F.col("driver_pay")) / F.col("fare") * 100, 2)
    ).toPandas()

platform_monthly["period"] = pd.to_datetime(
    platform_monthly["year"].astype(str) + "-" +
    platform_monthly["month"].astype(str).str.zfill(2)
).sort_values()
platform_monthly = platform_monthly.sort_values("period")

fig, axes = plt.subplots(1, 3, figsize=(18, 6))
fig.patch.set_facecolor(STYLE['bg'])

# Panel 1: Market share over time
ax = axes[0]
ax.set_facecolor(STYLE['bg'])
ax.plot(platform_monthly["period"], platform_monthly["uber_share"],
        color=STYLE['uber'], linewidth=2.5, marker='o', markersize=4, label="Uber (HV0005)")
ax.plot(platform_monthly["period"], platform_monthly["lyft_share"],
        color=STYLE['lyft'], linewidth=2.5, marker='o', markersize=4, label="Lyft (HV0003)")
ax.axvline(pd.Timestamp("2025-01-05"), color=STYLE['line'], linestyle='--', linewidth=1.5)
ax.set_ylabel("Market Share (%)")
ax.set_title("Market Share Over Time\n(CRZ Zones)", fontsize=11, fontweight='bold')
ax.legend(fontsize=9)
ax.tick_params(axis='x', rotation=30)
for label in ax.get_xticklabels():
    label.set_fontsize(7)

# Panel 2: Platform take rate over time
ax = axes[1]
ax.set_facecolor(STYLE['bg'])
ax.plot(platform_monthly["period"], platform_monthly["take_rate"],
        color=STYLE['subway'], linewidth=2.5, marker='o', markersize=4)
ax.axvline(pd.Timestamp("2025-01-05"), color=STYLE['line'], linestyle='--', linewidth=1.5,
           label="Pricing start")
# Baseline
pre_take = platform_monthly[platform_monthly["pre_post_flag"]=="pre"]["take_rate"].mean()
post_take = platform_monthly[platform_monthly["pre_post_flag"]=="post"]["take_rate"].mean()
ax.axhline(pre_take, color=STYLE['noncrz'], linestyle=':', alpha=0.7,
           label=f"Pre avg: {pre_take:.1f}%")
ax.axhline(post_take, color=STYLE['crz'], linestyle=':', alpha=0.7,
           label=f"Post avg: {post_take:.1f}%")
ax.set_ylabel("Platform Take Rate (%)\n(Fare − Driver Pay) / Fare")
ax.set_title("Platform Take Rate Over Time\n(CRZ Zones)", fontsize=11, fontweight='bold')
ax.legend(fontsize=8)
ax.tick_params(axis='x', rotation=30)
for label in ax.get_xticklabels():
    label.set_fontsize(7)

# Panel 3: Pre vs post comparison by platform and zone type
ax = axes[2]
ax.set_facecolor(STYLE['bg'])

platform_crz = platform[platform["in_crz"]==True].set_index("pre_post_flag")
categories   = ["Uber share", "Lyft share", "Platform take %"]
pre_vals     = [platform_crz.loc["pre","uber_share"]  if "pre"  in platform_crz.index else 0,
                platform_crz.loc["pre","lyft_share"]  if "pre"  in platform_crz.index else 0,
                platform_crz.loc["pre","platform_take"] if "pre" in platform_crz.index else 0]
post_vals    = [platform_crz.loc["post","uber_share"] if "post" in platform_crz.index else 0,
                platform_crz.loc["post","lyft_share"] if "post" in platform_crz.index else 0,
                platform_crz.loc["post","platform_take"] if "post" in platform_crz.index else 0]

x    = np.arange(len(categories))
w    = 0.35
b1   = ax.bar(x - w/2, pre_vals,  w, label="Pre-pricing",  color=STYLE['noncrz'], alpha=0.85)
b2   = ax.bar(x + w/2, post_vals, w, label="Post-pricing", color=STYLE['crz'],    alpha=0.85)

for bar in b1:
    ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.2,
            f"{bar.get_height():.1f}%", ha='center', va='bottom', fontsize=8)
for bar in b2:
    ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.2,
            f"{bar.get_height():.1f}%", ha='center', va='bottom', fontsize=8)

ax.set_xticks(x)
ax.set_xticklabels(categories, fontsize=9)
ax.set_ylabel("Percentage (%)")
ax.set_title("Platform Metrics: Pre vs Post\n(CRZ Zones)", fontsize=11, fontweight='bold')
ax.legend(fontsize=9)

fig.suptitle(
    "Platform Asymmetry: Did Uber and Lyft Respond Differently to Congestion Pricing?\n"
    "Market share, take rate, and driver pay across policy periods",
    fontsize=13, fontweight='bold', y=1.01
)
plt.tight_layout()
plt.savefig("data/output/plots/10_platform_asymmetry.png", dpi=150, bbox_inches='tight')
plt.close()
print("    Platform analysis complete")

# ═══════════════════════════════════════════════════════════════
# 3. FARE PASSTHROUGH ANALYSIS
#    How much of the $1.50 cbd_congestion_fee was passed to riders?
# ═══════════════════════════════════════════════════════════════
print("\n[3/6] Fare passthrough analysis...")

fare_monthly = hvfhv.filter(F.col("in_crz") == True) \
    .groupBy("year","month","pre_post_flag") \
    .agg(
        F.avg("avg_fare").alias("avg_fare"),
        F.avg("avg_driver_pay").alias("avg_driver_pay"),
        F.avg("avg_cbd_congestion_fee").alias("avg_fee"),
        F.avg("avg_congestion_surcharge").alias("avg_surcharge"),
        F.sum("trip_count").alias("trips"),
    ).toPandas()

fare_monthly["period"] = pd.to_datetime(
    fare_monthly["year"].astype(str) + "-" +
    fare_monthly["month"].astype(str).str.zfill(2)
)
fare_monthly = fare_monthly.sort_values("period")

# Compute passthrough: avg fare change / fee amount
pre_avg_fare  = fare_monthly[fare_monthly["pre_post_flag"]=="pre"]["avg_fare"].mean()
post_avg_fare = fare_monthly[fare_monthly["pre_post_flag"]=="post"]["avg_fare"].mean()
fare_increase = post_avg_fare - pre_avg_fare
fee_amount    = 1.50
passthrough   = fare_increase / fee_amount * 100

# Driver pay passthrough
pre_pay   = fare_monthly[fare_monthly["pre_post_flag"]=="pre"]["avg_driver_pay"].mean()
post_pay  = fare_monthly[fare_monthly["pre_post_flag"]=="post"]["avg_driver_pay"].mean()
pay_change = post_pay - pre_pay

print(f"    Pre avg fare:  ${pre_avg_fare:.2f}")
print(f"    Post avg fare: ${post_avg_fare:.2f}")
print(f"    Fare increase: ${fare_increase:.2f}")
print(f"    Fee amount:    ${fee_amount:.2f}")
print(f"    Passthrough rate: {passthrough:.1f}%")
print(f"    Platform absorbed: ${fee_amount - fare_increase:.2f} ({100-passthrough:.1f}%)")

fig, axes = plt.subplots(1, 3, figsize=(18, 7))
fig.patch.set_facecolor(STYLE['bg'])

# Panel 1: Fare components waterfall
ax = axes[0]
ax.set_facecolor(STYLE['bg'])
components  = ["Base fare\n(pre)", "Fare\nchange", "Fee\namount", "Platform\nabsorbed", "Base fare\n(post)"]
values      = [pre_avg_fare, fare_increase, fee_amount, -(fee_amount - fare_increase), post_avg_fare]
bar_colors  = [STYLE['noncrz'], STYLE['pos'] if fare_increase>0 else STYLE['neg'],
               STYLE['crz'], STYLE['neutral'], STYLE['crz']]
running     = [0, pre_avg_fare, pre_avg_fare + fare_increase,
               pre_avg_fare + fare_increase, 0]

for i, (comp, val, bot, col) in enumerate(zip(components, values, running, bar_colors)):
    if i in [0, 4]:
        ax.bar(i, val, bottom=0, color=col, alpha=0.85, width=0.6)
        ax.text(i, val + 0.1, f"${val:.2f}", ha='center', fontsize=9, fontweight='bold')
    else:
        ax.bar(i, val, bottom=bot, color=col, alpha=0.85, width=0.6)
        sign = "+" if val > 0 else ""
        ax.text(i, bot + val + (0.1 if val > 0 else -0.3),
                f"{sign}${val:.2f}", ha='center', fontsize=9, fontweight='bold')

ax.set_xticks(range(len(components)))
ax.set_xticklabels(components, fontsize=8)
ax.set_ylabel("Average Fare ($)")
ax.set_title(f"Fare Passthrough Breakdown\n${fee_amount:.2f} fee → ${fare_increase:.2f} fare increase ({passthrough:.0f}% passthrough)",
             fontsize=10, fontweight='bold')

# Panel 2: Monthly fare and driver pay trends
ax = axes[1]
ax.set_facecolor(STYLE['bg'])
ax.plot(fare_monthly["period"], fare_monthly["avg_fare"],
        color=STYLE['crz'], linewidth=2.5, marker='o', markersize=4, label="Avg fare")
ax.plot(fare_monthly["period"], fare_monthly["avg_driver_pay"],
        color=STYLE['subway'], linewidth=2.5, marker='s', markersize=4, label="Avg driver pay")
ax.fill_between(fare_monthly["period"],
                fare_monthly["avg_driver_pay"], fare_monthly["avg_fare"],
                alpha=0.15, color=STYLE['neutral'], label="Platform margin")
ax.axvline(pd.Timestamp("2025-01-05"), color=STYLE['line'], linestyle='--', linewidth=1.5)
ax.set_ylabel("Amount ($)")
ax.set_title("Fare vs Driver Pay Over Time\n(CRZ Zones)", fontsize=11, fontweight='bold')
ax.legend(fontsize=9)
ax.tick_params(axis='x', rotation=30)
for label in ax.get_xticklabels():
    label.set_fontsize(7)

# Panel 3: Passthrough donut chart
ax = axes[2]
ax.set_facecolor(STYLE['bg'])
sizes  = [passthrough, 100 - passthrough]
labels = [f"Passed to riders\n{passthrough:.1f}%\n(${fare_increase:.2f})",
          f"Absorbed by platform\n{100-passthrough:.1f}%\n(${fee_amount-fare_increase:.2f})"]
colors = [STYLE['crz'], STYLE['noncrz']]
wedges, texts = ax.pie(sizes, labels=labels, colors=colors, startangle=90,
                        wedgeprops=dict(width=0.5), textprops={'fontsize': 10})
ax.text(0, 0, f"${fee_amount:.2f}\nfee", ha='center', va='center',
        fontsize=12, fontweight='bold')
ax.set_title(f"$1.50 Congestion Fee\nPassthrough Rate", fontsize=11, fontweight='bold')

fig.suptitle(
    f"Fare Passthrough: Platforms Passed {passthrough:.0f}% of the $1.50 Fee to Riders, Absorbed {100-passthrough:.0f}%\n"
    f"Average fare increased ${fare_increase:.2f} | Driver pay changed ${pay_change:+.2f}",
    fontsize=13, fontweight='bold', y=1.01
)
plt.tight_layout()
plt.savefig("data/output/plots/11_fare_passthrough.png", dpi=150, bbox_inches='tight')
plt.close()

passthrough_table = pd.DataFrame({
    "Metric": ["Pre-pricing avg fare","Post-pricing avg fare","Fare increase",
               "CBD congestion fee","Passthrough rate","Amount absorbed by platform",
               "Pre-pricing avg driver pay","Post-pricing avg driver pay","Driver pay change"],
    "Value":  [f"${pre_avg_fare:.2f}", f"${post_avg_fare:.2f}", f"${fare_increase:.2f}",
               f"${fee_amount:.2f}", f"{passthrough:.1f}%", f"${fee_amount-fare_increase:.2f}",
               f"${pre_pay:.2f}", f"${post_pay:.2f}", f"${pay_change:+.2f}"]
})
passthrough_table.to_csv("data/output/tables/fare_passthrough.csv", index=False)
print(f"    Passthrough rate: {passthrough:.1f}%")

# ═══════════════════════════════════════════════════════════════
# 4. SPATIAL SPILLOVER
#    Find non-CRZ zones adjacent to CRZ boundary
#    Test if trip volume increased post-pricing (displacement)
# ═══════════════════════════════════════════════════════════════
print("\n[4/6] Spatial spillover analysis...")

CRZ_ZONES = [
    4,12,13,24,41,42,43,45,48,50,68,74,75,79,87,88,90,
    100,103,107,113,114,116,120,125,127,128,137,140,141,
    142,143,144,151,152,153,158,161,162,163,164,166,170,
    186,194,202,209,211,224,229,230,231,232,233,234,236,
    237,238,239,243,244,246,249,261,262
]

zones_gdf = gpd.read_file(
    "data/raw/lookup/taxi_zones/taxi_zones/taxi_zones.shp"
).to_crs("EPSG:32618")  # UTM for accurate distance in meters

crz_gdf    = zones_gdf[zones_gdf["LocationID"].isin(CRZ_ZONES)].copy()
noncrz_gdf = zones_gdf[~zones_gdf["LocationID"].isin(CRZ_ZONES)].copy()

crz_union  = crz_gdf.geometry.union_all()

# Distance from each non-CRZ zone centroid to CRZ boundary
noncrz_gdf["dist_to_crz_m"] = noncrz_gdf.geometry.centroid.distance(crz_union.boundary)
noncrz_gdf["border_zone"]   = noncrz_gdf["dist_to_crz_m"] < 1000  # within 1km of CRZ edge
noncrz_gdf["dist_band"]     = pd.cut(
    noncrz_gdf["dist_to_crz_m"],
    bins=[0, 500, 1000, 2000, 5000, np.inf],
    labels=["0-500m","500m-1km","1-2km","2-5km",">5km"]
)

border_ids = noncrz_gdf[noncrz_gdf["border_zone"]]["LocationID"].tolist()
print(f"    Border zones (within 1km of CRZ): {len(border_ids)}")

spillover = fact.filter(~F.col("in_crz")) \
    .withColumn("is_border",
        F.col("PULocationID").isin(border_ids)
    ) \
    .groupBy("year","month","pre_post_flag","is_border") \
    .agg(F.sum("trip_count").alias("trips")) \
    .withColumn("monthly_avg",
        F.when(F.col("pre_post_flag")=="pre",
               F.col("trips") / 12)
         .otherwise(F.col("trips") / 8)
    ).toPandas()

spillover["period"] = pd.to_datetime(
    spillover["year"].astype(str) + "-" +
    spillover["month"].astype(str).str.zfill(2)
)
spillover = spillover.sort_values("period")

# Distance band analysis
dist_band_lookup = noncrz_gdf[["LocationID","dist_band","dist_to_crz_m"]].copy()
dist_band_spark  = spark.createDataFrame(
    dist_band_lookup.rename(columns={"LocationID":"PULocationID","dist_band":"dist_band","dist_to_crz_m":"dist_m"})
    .assign(dist_band=dist_band_lookup["dist_band"].astype(str))
)
spillover_band = fact.filter(~F.col("in_crz")) \
    .join(F.broadcast(dist_band_spark), on="PULocationID", how="inner") \
    .groupBy("pre_post_flag","dist_band") \
    .agg(F.avg("trip_count").alias("avg_trips")) \
    .toPandas()

spillover_pivot = spillover_band.pivot(
    index="dist_band", columns="pre_post_flag", values="avg_trips"
).reset_index().dropna()
spillover_pivot["pct_change"] = (
    (spillover_pivot["post"] - spillover_pivot["pre"]) / spillover_pivot["pre"] * 100
).round(2)

band_order = ["0-500m","500m-1km","1-2km","2-5km",">5km"]
spillover_pivot["dist_band"] = pd.Categorical(
    spillover_pivot["dist_band"], categories=band_order, ordered=True
)
spillover_pivot = spillover_pivot.sort_values("dist_band")

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(16, 7))
fig.patch.set_facecolor(STYLE['bg'])

# Left: Border vs non-border trips over time
ax1.set_facecolor(STYLE['bg'])
for is_border, label, color in [
    (True,  "Border zones (<1km from CRZ)", STYLE['crz']),
    (False, "Non-border zones",              STYLE['noncrz']),
]:
    s = spillover[spillover["is_border"]==is_border].sort_values("period")
    ax1.plot(s["period"], s["trips"]/1e6, color=color, linewidth=2.5,
             marker='o', markersize=4, label=label)
ax1.axvline(pd.Timestamp("2025-01-05"), color=STYLE['line'], linestyle='--',
            linewidth=1.5, label="Pricing start")
ax1.set_ylabel("Monthly Trips (Millions)")
ax1.set_title("Border vs Non-Border Zones\nTrip Volume Over Time", fontsize=11, fontweight='bold')
ax1.legend(fontsize=9)
ax1.tick_params(axis='x', rotation=30)
for label in ax1.get_xticklabels():
    label.set_fontsize(7)

# Right: Pct change by distance band
ax2.set_facecolor(STYLE['bg'])
bar_colors = [STYLE['pos'] if x > 0 else STYLE['neg'] for x in spillover_pivot["pct_change"]]
bars = ax2.bar(range(len(spillover_pivot)), spillover_pivot["pct_change"],
               color=bar_colors, alpha=0.85, width=0.6, edgecolor='white')
for bar, val in zip(bars, spillover_pivot["pct_change"]):
    ax2.text(bar.get_x() + bar.get_width()/2,
             bar.get_height() + (0.1 if val >= 0 else -0.5),
             f"{val:+.1f}%", ha='center', va='bottom' if val >= 0 else 'top',
             fontsize=10, fontweight='bold')
ax2.axhline(0, color=STYLE['line'], linewidth=1)
ax2.set_xticks(range(len(spillover_pivot)))
ax2.set_xticklabels(spillover_pivot["dist_band"].tolist(), fontsize=9)
ax2.set_xlabel("Distance from CRZ Boundary")
ax2.set_ylabel("% Change in Avg Trips (Pre → Post Pricing)")
ax2.set_title("Spillover Effect by Distance from CRZ\nDid Riders Shift to Just Outside the Zone?",
              fontsize=11, fontweight='bold')

fig.suptitle(
    "Spatial Spillover: Did Congestion Pricing Displace Riders to Just Outside the Zone?\n"
    "Non-CRZ zones within 1km of the boundary vs farther zones",
    fontsize=13, fontweight='bold', y=1.01
)
plt.tight_layout()
plt.savefig("data/output/plots/12_spatial_spillover.png", dpi=150, bbox_inches='tight')
plt.close()

spillover_pivot.to_csv("data/output/tables/spatial_spillover.csv", index=False)
print(f"    Spillover analysis complete")

# ═══════════════════════════════════════════════════════════════
# 5. WEATHER INTERACTION WITH PRICING
#    Regression: trips ~ post * is_rainy (+ controls)
#    Tests: is price elasticity lower on rainy days?
# ═══════════════════════════════════════════════════════════════
print("\n[5/6] Weather interaction with pricing...")

weather_df = fact.filter(
    (F.col("in_crz") == True) &
    (F.col("precip_in").isNotNull())
).groupBy("date","hour","pre_post_flag","is_rainy","is_rush_hour") \
    .agg(
        F.avg("trip_count").alias("avg_trips"),
        F.avg("precip_in").alias("precip"),
        F.avg("temp_f").alias("temp"),
    ).toPandas()

weather_df["post"]     = (weather_df["pre_post_flag"] == "post").astype(int)
weather_df["rainy"]    = weather_df["is_rainy"].astype(int)
weather_df["rush"]     = weather_df["is_rush_hour"].astype(int)
weather_df["log_trips"] = np.log1p(weather_df["avg_trips"])

# Model: log_trips ~ post + rainy + post:rainy + rush + temp
wx_model = smf.ols(
    "log_trips ~ post + rainy + post:rainy + rush + temp",
    data=weather_df.dropna(subset=["log_trips","post","rainy","rush","temp"])
).fit(cov_type='HC3')

coef_post        = wx_model.params.get("post", np.nan)
coef_rainy       = wx_model.params.get("rainy", np.nan)
coef_interaction = wx_model.params.get("post:rainy", np.nan)
pval_interaction = wx_model.pvalues.get("post:rainy", np.nan)

effect_dry   = np.expm1(coef_post) * 100
effect_rainy = np.expm1(coef_post + coef_interaction) * 100

print(f"    Pricing effect (dry days):   {effect_dry:+.2f}%")
print(f"    Pricing effect (rainy days): {effect_rainy:+.2f}%")
print(f"    Interaction p-value: {pval_interaction:.4f}")

# Group for visualization
wx_groups = weather_df.groupby(["pre_post_flag","rainy"])["avg_trips"].mean().reset_index()
wx_groups["label"] = wx_groups.apply(
    lambda r: f"{'Rainy' if r['rainy'] else 'Dry'} + {'Post' if r['pre_post_flag']=='post' else 'Pre'}",
    axis=1
)

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(16, 7))
fig.patch.set_facecolor(STYLE['bg'])

# Left: Interaction plot — pricing effect by weather
ax1.set_facecolor(STYLE['bg'])
pre_dry   = wx_groups[(wx_groups["pre_post_flag"]=="pre")  & (wx_groups["rainy"]==0)]["avg_trips"].values[0]
pre_rain  = wx_groups[(wx_groups["pre_post_flag"]=="pre")  & (wx_groups["rainy"]==1)]["avg_trips"].values[0]
post_dry  = wx_groups[(wx_groups["pre_post_flag"]=="post") & (wx_groups["rainy"]==0)]["avg_trips"].values[0]
post_rain = wx_groups[(wx_groups["pre_post_flag"]=="post") & (wx_groups["rainy"]==1)]["avg_trips"].values[0]

ax1.plot([0,1], [pre_dry,  post_dry],  color=STYLE['noncrz'], linewidth=2.5, marker='o',
         markersize=9, label="Dry days")
ax1.plot([0,1], [pre_rain, post_rain], color=STYLE['crz'],    linewidth=2.5, marker='s',
         markersize=9, label="Rainy days", linestyle='--')

for x_pos, y_pre, y_post, color in [
    (0.05, pre_dry,  post_dry,  STYLE['noncrz']),
    (0.05, pre_rain, post_rain, STYLE['crz']),
]:
    chg = (y_post - y_pre) / y_pre * 100
    ax1.annotate(f"{chg:+.1f}%",
                 xy=(1, y_post), xytext=(1.05, y_post),
                 fontsize=9, color=color, fontweight='bold', va='center')

ax1.set_xticks([0,1])
ax1.set_xticklabels(["Before pricing\n(2024)", "After pricing\n(2025)"], fontsize=10)
ax1.set_ylabel("Avg Trips per Zone-Hour")
ax1.set_title("Weather × Pricing Interaction\nDo Rainy Days Dampen the Pricing Effect?",
              fontsize=11, fontweight='bold')
ax1.legend(fontsize=10)

sig_str = "significant" if pval_interaction < 0.05 else "not significant"
ax1.text(0.5, 0.04,
         f"Interaction effect: {np.expm1(coef_interaction)*100:+.1f}%\n"
         f"(p={pval_interaction:.3f}, {sig_str})",
         transform=ax1.transAxes, ha='center', fontsize=9,
         bbox=dict(boxstyle='round,pad=0.4',
                   facecolor='#fde8ea' if pval_interaction < 0.05 else '#f0f4f8',
                   alpha=0.9))

# Right: Hourly trip volume by weather condition pre vs post
wx_hourly = fact.filter(
    (F.col("in_crz") == True) &
    (F.col("precip_in").isNotNull())
).groupBy("hour","pre_post_flag","is_rainy") \
    .agg(F.avg("trip_count").alias("avg_trips")) \
    .toPandas()

ax2.set_facecolor(STYLE['bg'])
for (flag, rainy), label, color, ls in [
    (("pre",  False), "Dry — before",   STYLE['noncrz'], '--'),
    (("post", False), "Dry — after",    STYLE['noncrz'], '-'),
    (("pre",  True),  "Rainy — before", STYLE['crz'],    '--'),
    (("post", True),  "Rainy — after",  STYLE['crz'],    '-'),
]:
    s = wx_hourly[(wx_hourly["pre_post_flag"]==flag) &
                  (wx_hourly["is_rainy"]==rainy)].sort_values("hour")
    if len(s):
        ax2.plot(s["hour"], s["avg_trips"], color=color, linewidth=2,
                 linestyle=ls, label=label, alpha=0.85)

ax2.set_xlabel("Hour of Day")
ax2.set_ylabel("Avg Trips per Zone-Hour")
ax2.set_xticks(range(0, 24, 3))
ax2.set_xticklabels([f"{h:02d}:00" for h in range(0, 24, 3)], rotation=25, fontsize=8)
ax2.set_title("Hourly Demand by Weather Condition\nPre vs Post Pricing", fontsize=11, fontweight='bold')
ax2.legend(fontsize=8, ncol=2)

fig.suptitle(
    "Weather as a Moderator: Is the Pricing Effect Smaller on Rainy Days?\n"
    f"Pricing effect: dry={effect_dry:+.1f}%, rainy={effect_rainy:+.1f}% | "
    f"Interaction p={pval_interaction:.3f}",
    fontsize=13, fontweight='bold', y=1.01
)
plt.tight_layout()
plt.savefig("data/output/plots/13_weather_interaction.png", dpi=150, bbox_inches='tight')
plt.close()
print(f"    Weather interaction complete. Dry: {effect_dry:+.2f}% | Rainy: {effect_rainy:+.2f}%")

# ═══════════════════════════════════════════════════════════════
# 6. PERSISTENCE: Logarithmic curve fit to modal shift index
#    Estimate when adoption plateaus
# ═══════════════════════════════════════════════════════════════
print("\n[6/6] Persistence / adoption curve fitting...")

modal = fact.filter(
    (F.col("in_crz") == True) &
    (F.col("modal_shift_index").isNotNull())
).groupBy("year","month") \
    .agg(F.avg("modal_shift_index").alias("avg_msi")) \
    .toPandas()

modal["period"] = pd.to_datetime(
    modal["year"].astype(str) + "-" +
    modal["month"].astype(str).str.zfill(2)
)
modal = modal.sort_values("period")

post_modal = modal[modal["period"] >= pd.Timestamp("2025-01-05")].copy().reset_index(drop=True)
post_modal["t"] = range(1, len(post_modal) + 1)  # months since pricing

# Fit: MSI(t) = a * log(t) + b
def log_curve(t, a, b):
    return a * np.log(t) + b

def sqrt_curve(t, a, b):
    return a * np.sqrt(t) + b

if len(post_modal) >= 3:
    popt_log,  _ = curve_fit(log_curve,  post_modal["t"], post_modal["avg_msi"])
    popt_sqrt, _ = curve_fit(sqrt_curve, post_modal["t"], post_modal["avg_msi"])

    # Extrapolate 18 months post-pricing
    t_future   = np.arange(1, 19)
    msi_log    = log_curve(t_future, *popt_log)
    msi_sqrt   = sqrt_curve(t_future, *popt_sqrt)

    # Plateau: where marginal gain < 0.01 per month
    plateau_t_log  = next((t for t in t_future if log_curve(t, *popt_log) - log_curve(t-1, *popt_log) < 0.01), None)
    plateau_val    = log_curve(plateau_t_log, *popt_log) if plateau_t_log else msi_log[-1]

    pre_baseline = modal[modal["period"] < pd.Timestamp("2025-01-05")]["avg_msi"].mean()

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(16, 7))
fig.patch.set_facecolor(STYLE['bg'])

# Left: Observed + fitted + extrapolated
ax1.set_facecolor(STYLE['bg'])
pre_modal = modal[modal["period"] < pd.Timestamp("2025-01-05")]
ax1.plot(pre_modal["period"], pre_modal["avg_msi"],
         color=STYLE['noncrz'], linewidth=2, marker='o', markersize=5, label="Pre-pricing (observed)")
ax1.plot(post_modal["period"], post_modal["avg_msi"],
         color=STYLE['subway'], linewidth=2.5, marker='o', markersize=7, label="Post-pricing (observed)")

# Future x-axis
future_periods = [post_modal["period"].max() + pd.DateOffset(months=i)
                  for i in range(1, 19 - len(post_modal) + 1)]
all_t_periods  = list(post_modal["period"]) + future_periods
ax1.plot(all_t_periods[:len(t_future)],
         msi_log, color=STYLE['subway'], linewidth=1.5, linestyle='--',
         alpha=0.7, label="Log fit + forecast")
ax1.plot(all_t_periods[:len(t_future)],
         msi_sqrt, color='#f4a261', linewidth=1.5, linestyle=':',
         alpha=0.7, label="Sqrt fit + forecast")

ax1.axvline(pd.Timestamp("2025-01-05"), color=STYLE['line'], linestyle='--', linewidth=1.5)
ax1.axhline(pre_baseline, color=STYLE['noncrz'], linestyle=':', alpha=0.6,
            label=f"Pre-pricing baseline ({pre_baseline:.2f})")

if plateau_t_log:
    if plateau_t_log <= len(all_t_periods):
        ax1.axhline(plateau_val, color=STYLE['subway'], linestyle=':', alpha=0.6,
                    label=f"Estimated plateau (~{plateau_val:.2f})")
        ax1.text(0.98, 0.55,
                 f"Plateau estimate:\nMonth {plateau_t_log} post-pricing\nMSI ≈ {plateau_val:.2f}",
                 transform=ax1.transAxes, ha='right', fontsize=9,
                 color=STYLE['subway'], fontweight='bold',
                 bbox=dict(boxstyle='round,pad=0.4', facecolor='#e8f8f5', alpha=0.85))

ax1.set_ylabel("Modal Shift Index (Subway / Ride-Hail)")
ax1.set_xlabel("Month")
ax1.set_title("Modal Shift Adoption Curve\nObserved + Logarithmic Forecast",
              fontsize=11, fontweight='bold')
ax1.legend(fontsize=8, loc='upper left')
ax1.tick_params(axis='x', rotation=30)
for label in ax1.get_xticklabels():
    label.set_fontsize(7)

# Right: Marginal gain per month (diminishing returns)
ax2.set_facecolor(STYLE['bg'])
marginal_log  = np.diff(msi_log)
marginal_sqrt = np.diff(msi_sqrt)
t_marginal    = t_future[1:]

ax2.plot(t_marginal, marginal_log,  color=STYLE['subway'], linewidth=2.5,
         marker='o', markersize=5, label="Log model")
ax2.plot(t_marginal, marginal_sqrt, color='#f4a261', linewidth=2,
         linestyle='--', marker='s', markersize=4, label="Sqrt model")
ax2.axhline(0.01, color=STYLE['crz'], linestyle=':', linewidth=1.5,
            label="Plateau threshold (0.01)")
ax2.axhline(0, color=STYLE['line'], linewidth=0.8)

if plateau_t_log:
    ax2.axvline(plateau_t_log, color=STYLE['crz'], linestyle='--', linewidth=1.5,
                label=f"Plateau at month {plateau_t_log}")

ax2.set_xlabel("Months Since Jan 5, 2025")
ax2.set_ylabel("Marginal MSI Gain per Month")
ax2.set_title("Diminishing Returns in Modal Shift\nWhen Does Adoption Stabilize?",
              fontsize=11, fontweight='bold')
ax2.legend(fontsize=9)

fig.suptitle(
    "Persistence Analysis: Subway Adoption is Still Growing — When Will It Plateau?\n"
    f"Log-curve fit to {len(post_modal)} months of post-pricing data | Extrapolated to 18 months",
    fontsize=13, fontweight='bold', y=1.01
)
plt.tight_layout()
plt.savefig("data/output/plots/14_persistence_adoption.png", dpi=150, bbox_inches='tight')
plt.close()
print("    Persistence analysis complete")

# ═══════════════════════════════════════════════════════════════
# SUMMARY RESULTS TABLE
# ═══════════════════════════════════════════════════════════════
print("\n" + "=" * 60)
print("EXTENDED ANALYSIS SUMMARY")
print("=" * 60)

summary = {
    "Analysis":  ["DiD causal effect", "Fare passthrough", "Platform absorbed",
                  "Weather interaction (sig?)", "Pricing effect dry days",
                  "Pricing effect rainy days", "Estimated MSI plateau"],
    "Finding":   [
        f"{did_effect_pct:+.1f}% (p={did_pval:.4f})",
        f"{passthrough:.1f}% of $1.50 fee",
        f"${fee_amount - fare_increase:.2f} per trip",
        "Yes" if pval_interaction < 0.05 else "No",
        f"{effect_dry:+.1f}%",
        f"{effect_rainy:+.1f}%",
        f"Month {plateau_t_log} post-pricing (MSI ≈ {plateau_val:.2f})" if plateau_t_log else "Not yet clear"
    ]
}
summary_df = pd.DataFrame(summary)
print(summary_df.to_string(index=False))
summary_df.to_csv("data/output/tables/extended_summary.csv", index=False)

print("\nAll plots: data/output/plots/09-14_*.png")
print("All tables: data/output/tables/")
spark.stop()