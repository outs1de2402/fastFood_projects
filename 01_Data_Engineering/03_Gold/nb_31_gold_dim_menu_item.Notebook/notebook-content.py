# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # nb_31_gold_dim_menu_item — GOLD: вимір позицій меню
# 
# **Вхід:** `lh_silver.slv_menu_item` (усі знімки).
# 
# **Вихід:** `lh_gold.dim_menu_item` (повний перезапис), ключ `item_key`.
# 
# Атрибути беруться з останнього знімка, де позиція була. `is_active` = позиція є в останньому знімку свого джерела.
# `first_seen_date` / `last_seen_date` показують, коли позиція з'явилась і коли зникла з меню.

# CELL ********************

%run nb_00_common

# CELL ********************

from pyspark.sql import Window

# CELL ********************

menu = read_table("silver", "slv_menu_item")
last_by_source = menu.groupBy("source_id").agg(F.max("snapshot_date").alias("source_last_snapshot"))

w = Window.partitionBy("item_key").orderBy(F.col("snapshot_date").desc())
dim_menu_item = (menu
    .withColumn("_rn", F.row_number().over(w))
    .withColumn("first_seen_date", F.min("snapshot_date").over(Window.partitionBy("item_key")))
    .filter("_rn = 1")
    .join(last_by_source, "source_id")
    .select(
        "item_key",
        "item_name",
        F.concat_ws(" · ", "item_name", F.concat_ws(" ", "brand", "country_code")).alias("item_label"),
        "item_name_original",
        "variant",
        F.col("brand").alias("brand_name"),
        "country_code",
        "category",
        "is_combo", "is_spicy", "is_new",
        "first_seen_date",
        F.col("snapshot_date").alias("last_seen_date"),
        (F.col("snapshot_date") == F.col("source_last_snapshot")).alias("is_active"),
    ))

# CELL ********************

write_full(dim_menu_item, "gold", "dim_menu_item")
print(f"dim_menu_item: {dim_menu_item.count()} позицій")
