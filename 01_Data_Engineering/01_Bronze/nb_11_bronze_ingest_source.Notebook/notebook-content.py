# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # nb_11_bronze_ingest_source — BRONZE: один CSV → Delta "як є"
# 
# **Крок 2 з 2 у Bronze.** Pipeline запускає цей ноутбук **паралельно для кожного джерела** (ForEach),
# зі списку, який повернув `nb_10_bronze_detect_files`.
# 
# **Вхід:** `lh_bronze / Files / landing / inbox / <file_name>` (або архів за дату при повторному запуску).
# 
# **Вихід:** `lh_bronze.brz_<source_id>_menu`, напр. `brz_kfc_pl_menu`.
# 
# **Принципи Bronze:**
# - значення НЕ змінюються: усі колонки лишаються текстом, як у файлі. Змінюються тільки назви колонок (кирилиця → технічні англійські);
# - додаються технічні колонки: `_source_id, _brand, _country, _snapshot_date, _source_file, _batch_id, _ingested_at, _row_hash`;
# - перевіряється заголовок CSV: якщо джерело змінило формат, ноутбук падає, а не вантажить сміття;
# - після успішного завантаження файл переноситься в `landing/archive/<source_id>/<snapshot_date>/`, тобто inbox очищається, а оригінал зберігається;
# - **ідемпотентність:** повторний запуск за ту саму дату перезаписує зріз цієї дати (якщо файла вже немає в inbox, береться з архіву).
# 
# **Параметри:**
# | Параметр | Значення |
# |---|---|
# | `snapshot_date` | YYYY-MM-DD; порожньо = сьогодні |
# | `source_id` | одне джерело, напр. `kfc_pl`. **Порожньо = усі джерела** (зручно для ручного запуску) |
# | `batch_id` | id запуску pipeline (`@pipeline().RunId`) для простежуваності; порожньо = новий uuid |

# PARAMETERS CELL ********************

snapshot_date = ""   # YYYY-MM-DD; порожньо = сьогодні за Києвом. Pipeline передає дату з nb_10.
source_id = ""       # напр. "kfc_pl"; порожньо = усі джерела
batch_id = ""        # pipeline передає RunId

# CELL ********************

%run nb_00_common

# CELL ********************

SNAPSHOT_DATE = resolve_snapshot_date(snapshot_date)
BATCH_ID = batch_id.strip() or new_run_id()

selected = [s for s in SOURCES if not source_id.strip() or s["source_id"] == source_id.strip()]
if not selected:
    raise ValueError(f"Невідоме джерело '{source_id}'. Є: {[s['source_id'] for s in SOURCES]}")
print(f"Snapshot date: {SNAPSHOT_DATE} | batch_id: {BATCH_ID} | джерела: {[s['source_id'] for s in selected]}")

inbox = files_path("bronze", LANDING_INBOX)
archive_root = files_path("bronze", LANDING_ARCHIVE)

# CELL ********************

def read_source_csv(path):
    df = (spark.read
          .option("header", True)
          .option("encoding", "UTF-8")
          .option("quote", '"')
          .option("escape", '"')          # "Морозиво Наполеон ""Monaco""" → Морозиво Наполеон "Monaco"
          .option("multiLine", False)
          .option("inferSchema", False)    # у Bronze усе текст
          .csv(path))
    header = [c.replace("﻿", "").strip() for c in df.columns]   # файли збережені з BOM
    if header != EXPECTED_CSV_HEADER:
        raise ValueError(f"Неочікуваний заголовок у {path}: {header}. Очікували {EXPECTED_CSV_HEADER}")
    return df.toDF(*RAW_COLUMNS)


results, errors = [], []

for src in selected:
    sid, fname = src["source_id"], src["file_name"]
    inbox_file = f"{inbox}/{fname}"
    archive_dir = f"{archive_root}/{sid}/{SNAPSHOT_DATE}"
    archive_file = f"{archive_dir}/{fname}"

    if notebookutils.fs.exists(inbox_file):
        path, origin = inbox_file, "inbox"
    elif notebookutils.fs.exists(archive_file):
        path, origin = archive_file, "archive (повторний запуск)"
    else:
        msg = f"{fname}: файла немає ні в inbox, ні в архіві за {SNAPSHOT_DATE}"
        (errors if src["required"] else results).append(msg)
        print(("❌ " if src["required"] else "⚠️  ") + msg)
        continue

    try:
        df = (read_source_csv(path)
              .filter(F.col("item_name_raw").isNotNull() & (F.trim("item_name_raw") != ""))
              .withColumn("_source_id", F.lit(sid))
              .withColumn("_brand", F.lit(src["brand"]))
              .withColumn("_country", F.lit(src["country"]))
              .withColumn("_snapshot_date", F.lit(SNAPSHOT_DATE).cast("date"))
              .withColumn("_source_file", F.lit(f"{LANDING_ARCHIVE}/{sid}/{SNAPSHOT_DATE}/{fname}"))
              .withColumn("_batch_id", F.lit(BATCH_ID))
              .withColumn("_ingested_at", F.current_timestamp())
              .withColumn("_row_hash", F.xxhash64(*RAW_COLUMNS)))

        df = df.cache()
        rows = df.count()
        if rows == 0:
            raise ValueError("файл порожній")

        write_snapshot(df, "bronze", f"brz_{sid}_menu", f"_snapshot_date = '{SNAPSHOT_DATE}'")
        df.unpersist()

        if origin == "inbox":
            notebookutils.fs.mv(inbox_file, archive_file, True, True)   # create_path=True, overwrite=True
        results.append(f"{sid}: {rows} рядків ({origin})")
    except Exception as e:
        errors.append(f"{sid}: {e}")
        print(f"❌ {sid}: {e}")

# CELL ********************

print("\n=== Підсумок Bronze ===")
for r in results:
    print("  ", r)
if errors:
    raise Exception("Bronze завершився з помилками:\n - " + "\n - ".join(errors))
print("✅ Bronze завантажено")
