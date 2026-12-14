# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # nb_21_silver_fx_rates — SILVER: курси валют НБУ на дату знімка
# 
# **Вхід:** API НБУ (`NBU_API_URL` у `nb_00_common`); запасний варіант — `FX_MANUAL_RATES`.
# 
# **Вихід:** `lh_silver.ref_fx_rate`: курс «UAH за 1 одиницю валюти», зріз за `rate_date` (перезапуск не дублює).
# 
# **Які валюти:** валюти всіх країн із `SOURCES` + валюти перемикача звіту (`DISPLAY_CURRENCIES`). UAH = 1.
# 
# **Чому окремий ноутбук:** це єдиний крок із зовнішнім API. Якщо НБУ недоступне, одразу видно,
# що проблема в курсах, а не в парсингу меню, і цей крок можна перезапустити окремо.

# PARAMETERS CELL ********************

snapshot_date = ""   # YYYY-MM-DD; порожньо = сьогодні за Києвом. Pipeline передає дату з nb_10.

# CELL ********************

%run nb_00_common

# CELL ********************

import requests

SNAPSHOT_DATE = resolve_snapshot_date(snapshot_date)
print(f"Snapshot date: {SNAPSHOT_DATE}")

# CELL ********************

needed = ({COUNTRIES[s["country"]]["currency_code"] for s in SOURCES}
          | {c["currency_code"] for c in DISPLAY_CURRENCIES}) - {BASE_CURRENCY}

yyyymmdd = SNAPSHOT_DATE.replace("-", "")
rates = [(SNAPSHOT_DATE, BASE_CURRENCY, 1.0, "base")]
missing = []

for cur in sorted(needed):
    rate, source = None, None
    try:
        resp = requests.get(NBU_API_URL.format(currency=cur, yyyymmdd=yyyymmdd), timeout=20)
        resp.raise_for_status()
        data = resp.json()
        if data:
            rate, source = float(data[0]["rate"]), "NBU API"
    except Exception as e:
        print(f"⚠️  НБУ API для {cur}: {e}")
    if rate is None:
        rate = FX_MANUAL_RATES.get(SNAPSHOT_DATE, {}).get(cur)
        source = "manual (nb_00_common.FX_MANUAL_RATES)" if rate else None
    if rate is None:
        missing.append(cur)
    else:
        rates.append((SNAPSHOT_DATE, cur, rate, source))
        print(f"  1 {cur} = {rate} UAH  [{source}]")

if missing:
    raise Exception(f"Немає курсу для {missing} на {SNAPSHOT_DATE}. Додайте вручну в nb_00_common → FX_MANUAL_RATES "
                    f'{{"{SNAPSHOT_DATE}": {{"{missing[0]}": <курс>}}}} і перезапустіть.')

fx = (spark.createDataFrame(rates, "rate_date STRING, currency_code STRING, rate_to_uah DOUBLE, rate_source STRING")
      .withColumn("rate_date", F.to_date("rate_date"))
      .withColumn("_loaded_at", F.current_timestamp()))

write_snapshot(fx, "silver", "ref_fx_rate", f"rate_date = '{SNAPSHOT_DATE}'")
display(fx)
