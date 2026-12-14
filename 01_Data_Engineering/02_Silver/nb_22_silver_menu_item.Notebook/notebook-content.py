# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # nb_22_silver_menu_item — SILVER: очищене, типізоване, уніфіковане меню
# 
# **Вхід:** 5 таблиць `lh_bronze.brz_*_menu` (зріз за `snapshot_date`).
# 
# **Вихід (`lh_silver`):**
# - `slv_menu_item`: одна таблиця для всіх брендів і країн, 1 рядок = 1 позиція меню на дату знімка;
# - `slv_menu_item_quarantine`: рядки, які не можна використовувати (немає ціни або валюти), з причиною.
# 
# **Що відбувається з кожним рядком** (логіка в `nb_00_common.parse_menu_row`, протестована локально):
# 1. назва: виправлення змішаних алфавітів (`CОУС` з латинською C → `СОУС`), винесення варіанту
#    `(стандартна, пухке тісто…)` в окрему колонку, прибирання позначки `NEW` у прапорець `is_new`, КАПС → звичайний регістр;
# 2. ціна: `від 297 UAH` → `price_local=297`, `currency_code=UAH`, `is_price_from=true`;
# 3. КБЖВ: `245.7/10/10.9/26.1` → 4 числові колонки на 100 г, `н.д.` → NULL;
# 4. грамовка: `530 г` / `330 мл` / `від 290 г` → `weight_g` / `volume_ml` / `is_weight_from`;
# 5. категорія за правилами `CATEGORY_RULES` + `category_rule_id` (видно, яке правило спрацювало);
# 6. прапорці `is_combo`, `is_spicy`, кількість штук `pieces` (для курки й бакетів);
# 7. `item_key` = стабільний хеш (бренд + країна + назва): той самий товар має той самий ключ у різні дати.
# 
# **Запис:** зріз за `_snapshot_date` (replaceWhere), тобто перезапуск не дублює дані.

# PARAMETERS CELL ********************

snapshot_date = ""   # YYYY-MM-DD; порожньо = сьогодні за Києвом. Pipeline передає дату з nb_10.

# CELL ********************

%run nb_00_common

# CELL ********************

from functools import reduce
from pyspark.sql import Window

SNAPSHOT_DATE = resolve_snapshot_date(snapshot_date)
print(f"Snapshot date: {SNAPSHOT_DATE}")

# MARKDOWN ********************

# ### 1. Об'єднання bronze-джерел за дату

# CELL ********************

parts = []
for s in SOURCES:
    table = f"brz_{s['source_id']}_menu"
    if not table_exists("bronze", table):
        if s["required"]:
            raise RuntimeError(f"Немає таблиці lh_bronze.{table}. Запустіть pl_10_menu_load (Bronze).")
        continue
    parts.append(read_table("bronze", table).filter(F.col("_snapshot_date") == F.lit(SNAPSHOT_DATE).cast("date")))

bronze = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), parts)
print(f"Bronze-рядків за {SNAPSHOT_DATE}: {bronze.count()}")

# MARKDOWN ********************

# ### 2. Парсинг і стандартизація

# CELL ********************

parsed = (bronze
    .withColumn("p", parse_menu_udf("item_name_raw", "price_raw", "nutrition_raw", "weight_raw", "_brand", "_country"))
    .select(
        F.col("_snapshot_date").alias("snapshot_date"),
        F.col("_source_id").alias("source_id"),
        F.col("_brand").alias("brand"),
        F.col("_country").alias("country_code"),
        F.xxhash64(F.col("_brand"), F.col("_country"), F.lower(F.col("p.item_name"))).alias("item_key"),
        F.col("p.item_name").alias("item_name"),
        F.col("item_name_raw").alias("item_name_original"),
        F.col("p.variant").alias("variant"),
        F.col("p.category").alias("category"),
        F.col("p.category_rule_id").alias("category_rule_id"),
        F.col("p.price_local").cast("decimal(12,2)").alias("price_local"),
        F.col("p.currency_code").alias("currency_code"),
        F.col("p.is_price_from").alias("is_price_from"),
        F.col("p.weight_g").cast("decimal(10,1)").alias("weight_g"),
        F.col("p.volume_ml").cast("decimal(10,1)").alias("volume_ml"),
        F.col("p.is_weight_from").alias("is_weight_from"),
        F.col("p.kcal_100g").cast("decimal(8,2)").alias("kcal_100g"),
        F.col("p.protein_100g").cast("decimal(8,2)").alias("protein_100g"),
        F.col("p.fat_100g").cast("decimal(8,2)").alias("fat_100g"),
        F.col("p.carbs_100g").cast("decimal(8,2)").alias("carbs_100g"),
        F.col("p.pieces").alias("pieces"),
        F.col("p.is_combo").alias("is_combo"),
        F.col("p.is_spicy").alias("is_spicy"),
        F.col("p.is_new").alias("is_new"),
        F.col("p.had_homoglyph_fix").alias("had_homoglyph_fix"),
        "price_raw", "nutrition_raw", "weight_raw",
        F.col("_batch_id").alias("bronze_batch_id"),
        F.col("_row_hash").alias("bronze_row_hash"),
        F.current_timestamp().alias("_processed_at"),
    )).cache()

# MARKDOWN ********************

# ### 3. Карантин: рядки, які не можна використовувати
# Рядок не видаляється мовчки: він іде в `slv_menu_item_quarantine` з причиною, і його видно на сторінці Data Quality.

# CELL ********************

known_currencies = {c["currency_code"] for c in COUNTRIES.values()}
reason = (F.when(F.col("item_name").isNull(), F.lit("порожня назва"))
           .when(F.col("price_local").isNull(), F.lit("не вдалося розібрати ціну"))
           .when(F.col("price_local") <= 0, F.lit("ціна <= 0"))
           .when(~F.col("currency_code").isin(*known_currencies), F.lit("невідома валюта"))
           .when(F.col("currency_code") != F.col("expected_currency"), F.lit("валюта не відповідає країні")))

country_currency = spark.createDataFrame([(k, v["currency_code"]) for k, v in COUNTRIES.items()],
                                         "country_code STRING, expected_currency STRING")
checked = parsed.join(F.broadcast(country_currency), "country_code", "left").withColumn("dq_reason", reason)

quarantine = checked.filter(F.col("dq_reason").isNotNull())
valid = checked.filter(F.col("dq_reason").isNull()).drop("dq_reason", "expected_currency")

# MARKDOWN ********************

# ### 4. Дедуплікація
# Якщо в одному меню двічі та сама позиція (та сама назва), лишаємо один рядок (з максимальною ціною)
# і рахуємо, скільки прибрали: це метрика DQ.

# CELL ********************

w = Window.partitionBy("snapshot_date", "item_key").orderBy(F.col("price_local").desc())
valid = valid.withColumn("_rn", F.row_number().over(w))
duplicates = valid.filter("_rn > 1").count()
valid = valid.filter("_rn = 1").drop("_rn")
print(f"Дублікатів прибрано: {duplicates}")

# MARKDOWN ********************

# ### 5. Запис

# CELL ********************

write_snapshot(valid, "silver", "slv_menu_item", f"snapshot_date = '{SNAPSHOT_DATE}'")
write_snapshot(quarantine.drop("expected_currency"), "silver", "slv_menu_item_quarantine",
               f"snapshot_date = '{SNAPSHOT_DATE}'")

summary = (valid.groupBy("source_id").agg(
              F.count("*").alias("rows"),
              F.sum(F.col("kcal_100g").isNotNull().cast("int")).alias("with_kcal"),
              F.sum((F.col("weight_g").isNotNull() | F.col("volume_ml").isNotNull()).cast("int")).alias("with_weight"),
              F.sum(F.col("had_homoglyph_fix").cast("int")).alias("homoglyph_fixes"))
           .orderBy("source_id"))
display(summary)
display(valid.groupBy("category").count().orderBy(F.desc("count")))
parsed.unpersist()
