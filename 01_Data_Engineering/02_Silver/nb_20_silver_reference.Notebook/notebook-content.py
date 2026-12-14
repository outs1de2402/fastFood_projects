# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # nb_20_silver_reference — SILVER: статичні довідники
# 
# **Вхід:** налаштування з `nb_00_common` (бренди, країни, категорії, правила, валюти звіту).
# 
# **Вихід (`lh_silver`):**
# | Таблиця | Що це | Як пишеться |
# |---|---|---|
# | `ref_brand` | бренди + сегмент | повний перезапис |
# | `ref_country` | країни + валюта | повний перезапис |
# | `ref_category` | категорії, групи, порядок сортування | повний перезапис |
# | `ref_category_rule` | правила категоризації (видно в SQL, яке правило спрацювало) | повний перезапис |
# | `ref_display_currency` | валюти для перемикача у звіті | повний перезапис |
# 
# **Контроль конфігу:** якщо правило веде в неіснуючу категорію або в `SOURCES` є бренд/країна без опису,
# ноутбук падає до запису. Так помилка в налаштуваннях не доходить до звіту.
# 
# **Параметрів немає:** довідники не залежать від дати.

# CELL ********************

%run nb_00_common

# CELL ********************

ref_brand = spark.createDataFrame(
    [(b, v["brand_segment"], v["sort_order"]) for b, v in BRANDS.items()],
    "brand STRING, brand_segment STRING, sort_order INT")

ref_country = spark.createDataFrame(
    [(c, v["country_name"], v["country_name_en"], v["currency_code"], v["sort_order"]) for c, v in COUNTRIES.items()],
    "country_code STRING, country_name STRING, country_name_en STRING, currency_code STRING, sort_order INT")

ref_category = spark.createDataFrame(
    CATEGORIES, "category STRING, category_en STRING, category_group STRING, sort_order INT")

ref_category_rule = spark.createDataFrame(
    CATEGORY_RULES, "rule_id STRING, priority INT, brand STRING, country STRING, pattern STRING, category STRING")

ref_display_currency = spark.createDataFrame(
    [(c["currency_code"], c["currency_name"], c["sort_order"]) for c in DISPLAY_CURRENCIES],
    "currency_code STRING, currency_name STRING, sort_order INT")

# Контроль цілісності конфігу: кожне правило повинно вести в існуючу категорію
unknown = {r[5] for r in CATEGORY_RULES} - {c[0] for c in CATEGORIES}
if unknown:
    raise ValueError(f"CATEGORY_RULES посилаються на категорії, яких немає в CATEGORIES: {unknown}")
missing_brands = {s["brand"] for s in SOURCES} - set(BRANDS)
missing_countries = {s["country"] for s in SOURCES} - set(COUNTRIES)
if missing_brands or missing_countries:
    raise ValueError(f"У SOURCES є бренди/країни без опису в BRANDS/COUNTRIES: {missing_brands | missing_countries}")

for name, df in [("ref_brand", ref_brand), ("ref_country", ref_country), ("ref_category", ref_category),
                 ("ref_category_rule", ref_category_rule), ("ref_display_currency", ref_display_currency)]:
    write_full(df, "silver", name)
