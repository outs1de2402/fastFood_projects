# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # nb_10_bronze_detect_files — BRONZE: які файли є для завантаження
# 
# **Крок 1 з 2 у Bronze.** Нічого не завантажує, лише перевіряє, які CSV із `SOURCES` (nb_00_common) є:
# - у `lh_bronze / Files / landing / inbox` (нові файли);
# - або в архіві `landing/archive/<source_id>/<snapshot_date>/` (повторний запуск за ту саму дату).
# 
# **Результат для pipeline** (`notebookutils.notebook.exit`, JSON):
# ```json
# {"status": "FILES_FOUND", "snapshot_date": "2026-12-05", "sources": ["dominos_ua", "kfc_ua", ...]}
# ```
# | status | Що далі робить `pl_10_menu_load` |
# |---|---|
# | `FILES_FOUND` | паралельно запускає `nb_11_bronze_ingest_source` для кожного джерела зі списку, далі Silver → Gold → модель |
# | `NO_NEW_FILES` | файлів немає (запуск за розкладом без нових CSV). **Не помилка**: решта кроків пропускається |
# | *(помилка)* | є файли, але бракує обов'язкового джерела: pipeline зупиняється, неповне меню не потрапляє у звіт |
# 
# **Чому окремий крок:** дата знімка визначається **один раз** і передається всім наступним ноутбукам,
# тож навіть запуск о 23:59 не розірве дані між двома датами.

# PARAMETERS CELL ********************

snapshot_date = ""   # YYYY-MM-DD; порожньо = сьогодні за Києвом. Pipeline передає дату з nb_10.

# CELL ********************

%run nb_00_common

# CELL ********************

import json

SNAPSHOT_DATE = resolve_snapshot_date(snapshot_date)
inbox = files_path("bronze", LANDING_INBOX)
archive_root = files_path("bronze", LANDING_ARCHIVE)
print(f"Snapshot date: {SNAPSHOT_DATE}")

found, missing_required = [], []
for s in SOURCES:
    sid, fname = s["source_id"], s["file_name"]
    if notebookutils.fs.exists(f"{inbox}/{fname}"):
        found.append(sid)
        print(f"✔ {fname}: inbox")
    elif notebookutils.fs.exists(f"{archive_root}/{sid}/{SNAPSHOT_DATE}/{fname}"):
        found.append(sid)
        print(f"✔ {fname}: архів за {SNAPSHOT_DATE} (повторний запуск)")
    else:
        if s["required"]:
            missing_required.append(fname)
        print(("❌ " if s["required"] else "⚠️  ") + f"{fname}: файла немає")

# CELL ********************

if not found:
    status = "NO_NEW_FILES"
    print(f"ℹ️ Нових файлів за {SNAPSHOT_DATE} немає ні в inbox, ні в архіві. Завантаження пропущено.")
elif missing_required:
    raise Exception(f"За {SNAPSHOT_DATE} є файли не всіх обов'язкових джерел. Бракує: {missing_required}. "
                    "Покладіть їх у Files/landing/inbox і перезапустіть pl_10_menu_load.")
else:
    status = "FILES_FOUND"

result = {"status": status, "snapshot_date": SNAPSHOT_DATE, "sources": found}
print(result)
notebookutils.notebook.exit(json.dumps(result))
