# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # nb_30_gold_dim_reference — GOLD: довідникові виміри
# 
# **Вхід:** `lh_silver.ref_brand`, `ref_country`, `ref_category`, `ref_display_currency`.
# 
# **Вихід (`lh_gold`, повний перезапис):**
# | Таблиця | Ключ | Призначення у звіті |
# |---|---|---|
# | `dim_brand` | brand_key | слайсер/вісь "Бренд" |
# | `dim_country` | country_key | слайсер/вісь "Країна" |
# | `dim_category` | category_key | категорії з правильним порядком сортування |
# | `dim_display_currency` | — (без зв'язків) | перемикач валюти UAH / EUR / PLN |
# | `measure_table` | — | порожня таблиця-контейнер для мір (у моделі `_Measures`) |
# 
# **Ключі:** `xxhash64(натуральний ключ)`. Це bigint (оптимально для Direct Lake), детермінований
# (той самий бренд завжди має той самий ключ), тому факт і виміри будуються незалежно й паралельно.

# CELL ********************

%run nb_00_common

# CELL ********************

dim_brand = (read_table("silver", "ref_brand")
             .select(F.xxhash64("brand").alias("brand_key"), F.col("brand").alias("brand_name"),
                     "brand_segment", "sort_order"))

dim_country = (read_table("silver", "ref_country")
               .select(F.xxhash64("country_code").alias("country_key"), "country_code", "country_name",
                       "country_name_en", "currency_code", "sort_order"))

dim_category = (read_table("silver", "ref_category")
                .select(F.xxhash64("category").alias("category_key"), "category", "category_en",
                        "category_group", "sort_order"))

dim_display_currency = read_table("silver", "ref_display_currency")

measure_table = spark.createDataFrame([(1,)], "dummy INT")

# CELL ********************

for name, df in [("dim_brand", dim_brand), ("dim_country", dim_country), ("dim_category", dim_category),
                 ("dim_display_currency", dim_display_currency), ("measure_table", measure_table)]:
    write_full(df, "gold", name)
