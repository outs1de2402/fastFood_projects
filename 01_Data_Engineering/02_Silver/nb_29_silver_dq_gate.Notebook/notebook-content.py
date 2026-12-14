# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # nb_29_silver_dq_gate — SILVER: Quality Gate №1
# 
# **Навіщо:** це "шлагбаум" між Silver і Gold. Якщо критична перевірка (ERROR) не пройдена, ноутбук падає,
# pipeline зупиняється, і gold/звіт НЕ оновлюються. Замовник бачить вчорашні коректні дані, а не сьогоднішні зламані.
# 
# **Рівні:**
# - `ERROR`: зупиняє pipeline (немає даних від джерела, забагато карантину, немає курсу валют);
# - `WARN`: дані йдуть далі, але проблема видна на сторінці Data Quality (некатегоризовані позиції, підозріле КБЖВ);
# - `INFO`: метрики (покриття КБЖВ, виправлені назви, дублікати).
# 
# **Куди пишеться:** `lh_gold.audit_dq_log` (щоб звіт Data Quality бачив результати через семантичну модель).
# 
# **Вхід:** `slv_menu_item`, `slv_menu_item_quarantine`, `ref_fx_rate` за `snapshot_date`.

# PARAMETERS CELL ********************

snapshot_date = ""   # YYYY-MM-DD; порожньо = сьогодні за Києвом. Pipeline передає дату з nb_10.

# CELL ********************

%run nb_00_common

# CELL ********************

SNAPSHOT_DATE = resolve_snapshot_date(snapshot_date)
d = F.lit(SNAPSHOT_DATE).cast("date")

menu = read_table("silver", "slv_menu_item").filter(F.col("snapshot_date") == d).cache()
quar = (read_table("silver", "slv_menu_item_quarantine").filter(F.col("snapshot_date") == d)
        if table_exists("silver", "slv_menu_item_quarantine") else menu.limit(0).withColumn("dq_reason", F.lit(None).cast("string")))
fx = read_table("silver", "ref_fx_rate").filter(F.col("rate_date") == d)

dq = DQRun("silver", SNAPSHOT_DATE)
total = menu.count()

# MARKDOWN ********************

# ### Перевірки по кожному джерелу

# CELL ********************

for s in SOURCES:
    sid = s["source_id"]
    src_rows = menu.filter(F.col("source_id") == sid).count()
    src_quar = quar.filter(F.col("source_id") == sid).count()
    src_total = src_rows + src_quar

    dq.check("source_has_rows", 0 if src_rows > 0 else 1, src_total,
             severity="ERROR" if s["required"] else "WARN", scope=sid,
             details="джерело не дало жодного валідного рядка" if src_rows == 0 else "")

    share = (src_quar / src_total) if src_total else 0
    dq.check("quarantine_share", src_quar if share > DQ_MAX_QUARANTINE_SHARE else 0, src_total,
             severity="ERROR", scope=sid, details=f"{share:.1%} у карантині (поріг {DQ_MAX_QUARANTINE_SHARE:.0%})")
    if src_quar:
        dq.check("quarantined_rows", src_quar, src_total, severity="WARN", scope=sid,
                 details="; ".join(r["dq_reason"] for r in quar.filter(F.col("source_id") == sid)
                                   .select("dq_reason").distinct().collect()))

    with_kcal = menu.filter((F.col("source_id") == sid) & F.col("kcal_100g").isNotNull()).count()
    dq.metric("nutrition_coverage_rows", with_kcal, src_rows, scope=sid,
              details=f"{(with_kcal / src_rows if src_rows else 0):.0%} позицій мають калорійність")

# MARKDOWN ********************

# ### Перевірки по всьому меню

# CELL ********************

uncat = menu.filter(F.col("category") == UNCATEGORIZED)
dq.check("uncategorized_items", uncat.count(), total, severity="WARN",
         details=", ".join(r["item_name"] for r in uncat.select("item_name").limit(20).collect())
                 + " → додайте правило в CATEGORY_RULES")

dq.check("kcal_out_of_range",
         menu.filter((F.col("kcal_100g") < 0) | (F.col("kcal_100g") > DQ_KCAL_MAX_PER_100G)).count(),
         total, severity="WARN", details=f"ккал/100г поза [0, {DQ_KCAL_MAX_PER_100G}]")

energy = 4 * F.col("protein_100g") + 9 * F.col("fat_100g") + 4 * F.col("carbs_100g")
mismatch = menu.filter(F.col("kcal_100g").isNotNull() & F.col("protein_100g").isNotNull()
                       & F.col("fat_100g").isNotNull() & F.col("carbs_100g").isNotNull() & (F.col("kcal_100g") > 0)
                       & (F.abs(energy - F.col("kcal_100g")) / F.col("kcal_100g") > DQ_MACRO_ENERGY_TOLERANCE))
dq.check("macro_energy_mismatch", mismatch.count(), total, severity="WARN",
         details="4·Б + 9·Ж + 4·В відрізняється від ккал більше ніж на "
                 f"{DQ_MACRO_ENERGY_TOLERANCE:.0%}: " + ", ".join(r["item_name"] for r in mismatch.limit(10).collect()))

dup = menu.groupBy("item_key").count().filter("count > 1").count()
dq.check("duplicate_item_key", dup, total, severity="ERROR", details="після дедуплікації дублів бути не може")

dq.metric("homoglyph_fixes", menu.filter("had_homoglyph_fix").count(), total,
          details="назви, де латинські літери замінено на кириличні (або навпаки)")
dq.metric("price_from_items", menu.filter("is_price_from").count(), total,
          details="ціни з позначкою 'від' (мінімальна ціна, напр. найменший розмір піци)")

needed = {c["currency_code"] for c in COUNTRIES.values()} | {c["currency_code"] for c in DISPLAY_CURRENCIES}
have = {r["currency_code"] for r in fx.select("currency_code").collect()}
dq.check("fx_rates_available", len(needed - have), len(needed), severity="ERROR",
         details=f"немає курсу: {sorted(needed - have)}" if needed - have else "")

menu.unpersist()
dq.finish()
