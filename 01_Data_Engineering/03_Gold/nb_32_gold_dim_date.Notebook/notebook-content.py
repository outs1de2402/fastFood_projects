# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # nb_32_gold_dim_date — GOLD: календар
# 
# **Вхід:** дати знімків із `lh_silver.slv_menu_item` + межі `DIM_DATE_START` / `DIM_DATE_END` з `nb_00_common`.
# 
# **Вихід:** `lh_gold.dim_date` (повний перезапис), ключ `date_key` (YYYYMMDD).
# 
# | Колонка | Навіщо |
# |---|---|
# | `is_snapshot_date` | день, за який є знімок меню |
# | `is_latest_snapshot` | останній знімок: фільтр рівня звіту «актуальне меню» |
# | `month_name` | українська назва місяця (сортується за `month`) |

# CELL ********************

%run nb_00_common

# CELL ********************

menu = read_table("silver", "slv_menu_item")

# CELL ********************

snapshots = [r["snapshot_date"] for r in menu.select("snapshot_date").distinct().collect()]
latest = max(snapshots) if snapshots else None
start = min([DIM_DATE_START] + [str(s) for s in snapshots])
end = max([DIM_DATE_END] + [str(s) for s in snapshots])

months_ua = F.array(*[F.lit(m) for m in ["Січень", "Лютий", "Березень", "Квітень", "Травень", "Червень", "Липень",
                                        "Серпень", "Вересень", "Жовтень", "Листопад", "Грудень"]])

dim_date = (spark.sql(f"SELECT explode(sequence(to_date('{start}'), to_date('{end}'), interval 1 day)) AS date")
    .select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.element_at(months_ua, F.month("date")).alias("month_name"),
        F.date_format("date", "yyyy-MM").alias("year_month"),
        F.dayofmonth("date").alias("day"),
        F.col("date").isin(*snapshots).alias("is_snapshot_date") if snapshots else F.lit(False).alias("is_snapshot_date"),
        (F.col("date") == F.lit(latest)).alias("is_latest_snapshot") if latest else F.lit(False).alias("is_latest_snapshot"),
    ))

# CELL ********************

write_full(dim_date, "gold", "dim_date")
print(f"Останній знімок: {latest}")
