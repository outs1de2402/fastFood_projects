# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # nb_39_gold_dq_gate — GOLD: Quality Gate №2 (цілісність моделі)
# 
# **Навіщо:** перед оновленням семантичної моделі переконатися, що зіркова схема цілісна.
# Інакше у звіті з'являються рядки "(Blank)", суми не сходяться, або позиції зникають.
# 
# | Перевірка | Що ловить |
# |---|---|
# | `reconciliation_rows` | кількість рядків факту = кількості рядків silver (нічого не загубили при join-ах) |
# | `reconciliation_price_sum` | сума цін у локальній валюті збігається з silver |
# | `orphan_<dim>` | ключ у факті, якого немає у вимірі → у звіті "(Blank)" |
# | `unique_<dim>` | дублікат ключа у вимірі → помилка зв'язку 1:* у моделі |
# | `price_eur_not_null` | кожна ціна сконвертована в EUR |
# 
# Усі перевірки ERROR. Якщо хоча б одна не пройдена, pipeline не оновлює семантичну модель.

# PARAMETERS CELL ********************

snapshot_date = ""   # YYYY-MM-DD; порожньо = сьогодні за Києвом. Pipeline передає дату з nb_10.

# CELL ********************

%run nb_00_common

# CELL ********************

SNAPSHOT_DATE = resolve_snapshot_date(snapshot_date)
DATE_KEY = int(SNAPSHOT_DATE.replace("-", ""))

fact = read_table("gold", "fact_menu_price").filter(F.col("date_key") == DATE_KEY).cache()
silver = read_table("silver", "slv_menu_item").filter(F.col("snapshot_date") == F.lit(SNAPSHOT_DATE).cast("date"))

dq = DQRun("gold", SNAPSHOT_DATE)
n_fact, n_silver = fact.count(), silver.count()

dq.check("reconciliation_rows", abs(n_fact - n_silver), n_silver, details=f"fact={n_fact}, silver={n_silver}")

s_fact = fact.agg(F.sum("price_local")).first()[0] or 0
s_silver = silver.agg(F.sum("price_local")).first()[0] or 0
dq.check("reconciliation_price_sum", 0 if s_fact == s_silver else 1, 1, details=f"fact={s_fact}, silver={s_silver}")

dq.check("price_eur_not_null", fact.filter(F.col("price_eur").isNull()).count(), n_fact)

dims = {
    "dim_brand": "brand_key",
    "dim_country": "country_key",
    "dim_category": "category_key",
    "dim_menu_item": "item_key",
    "dim_date": "date_key",
}
for dim, key in dims.items():
    dim_df = read_table("gold", dim)
    orphans = fact.join(dim_df.select(key), key, "left_anti").count()
    dq.check(f"orphan_{dim}", orphans, n_fact, scope=key)
    dups = dim_df.groupBy(key).count().filter("count > 1").count()
    dq.check(f"unique_{dim}", dups, dim_df.count(), scope=key)

fact.unpersist()
dq.finish()
