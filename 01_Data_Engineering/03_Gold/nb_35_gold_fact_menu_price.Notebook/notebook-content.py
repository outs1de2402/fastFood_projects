# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # nb_35_gold_fact_menu_price — GOLD: факт цін меню
# 
# **Зерно (grain):** 1 рядок = 1 позиція меню × бренд × країна × дата знімка.
# 
# **Вхід:** `lh_silver.slv_menu_item` + `lh_silver.ref_fx_rate` (зріз за `snapshot_date`).
# 
# **Вихід:** `lh_gold.fact_menu_price`, зріз за `date_key` (replaceWhere). Історія попередніх знімків зберігається.
# 
# **Що рахується тут, а не в DAX** (правило: рядкові обчислення в Gold, агрегації в DAX):
# - ціни в трьох валютах за курсом НБУ на дату знімка: `price_uah`, `price_eur`, `price_pln`;
# - `kcal_item` = ккал/100г × вага / 100, `protein_item_g`: калорії й білок на всю порцію;
# - `has_nutrition`, `has_weight`: прапорці для мір покриття та коректних середніх.

# PARAMETERS CELL ********************

snapshot_date = ""   # YYYY-MM-DD; порожньо = сьогодні за Києвом. Pipeline передає дату з nb_10.

# CELL ********************

%run nb_00_common

# CELL ********************

SNAPSHOT_DATE = resolve_snapshot_date(snapshot_date)
DATE_KEY = int(SNAPSHOT_DATE.replace("-", ""))
d = F.lit(SNAPSHOT_DATE).cast("date")

menu = read_table("silver", "slv_menu_item").filter(F.col("snapshot_date") == d)
rates = {r["currency_code"]: float(r["rate_to_uah"])
         for r in read_table("silver", "ref_fx_rate").filter(F.col("rate_date") == d).collect()}
print(f"Курси на {SNAPSHOT_DATE} (UAH за 1): {rates}")

for cur in ["EUR", "PLN"] + list({c["currency_code"] for c in COUNTRIES.values()}):
    if cur not in rates:
        raise RuntimeError(f"Немає курсу {cur} на {SNAPSHOT_DATE}. Запустіть nb_21_silver_fx_rates.")

rate_map = F.create_map(*[F.lit(x) for kv in rates.items() for x in kv])

# CELL ********************

price_uah = F.col("price_local").cast("double") * F.element_at(rate_map, F.col("currency_code"))

fact = (menu.select(
        "item_key",
        F.xxhash64("brand").alias("brand_key"),
        F.xxhash64("country_code").alias("country_key"),
        F.xxhash64("category").alias("category_key"),
        F.lit(DATE_KEY).alias("date_key"),
        "currency_code",
        "price_local",
        F.element_at(rate_map, F.col("currency_code")).cast("decimal(12,6)").alias("fx_rate_to_uah"),
        price_uah.cast("decimal(12,2)").alias("price_uah"),
        (price_uah / F.lit(rates["EUR"])).cast("decimal(12,2)").alias("price_eur"),
        (price_uah / F.lit(rates["PLN"])).cast("decimal(12,2)").alias("price_pln"),
        "is_price_from",
        "weight_g", "volume_ml", "is_weight_from",
        (F.col("weight_g").isNotNull()).alias("has_weight"),
        "kcal_100g", "protein_100g", "fat_100g", "carbs_100g",
        (F.col("kcal_100g").isNotNull()).alias("has_nutrition"),
        (F.col("kcal_100g") * F.col("weight_g") / 100).cast("decimal(10,1)").alias("kcal_item"),
        (F.col("protein_100g") * F.col("weight_g") / 100).cast("decimal(10,1)").alias("protein_item_g"),
        "pieces",
        F.current_timestamp().alias("_loaded_at"),
    ))

write_snapshot(fact, "gold", "fact_menu_price", f"date_key = {DATE_KEY}")
display(fact.groupBy("currency_code").agg(F.count("*").alias("rows"),
                                         F.round(F.avg("price_eur"), 2).alias("avg_price_eur")))
