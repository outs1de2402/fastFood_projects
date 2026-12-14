# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # nb_00_common — налаштування і спільні функції проєкту
# 
# **Що це:** не шар даних, а спільний код. Сам нічого не читає і не пише.
# Ноутбуки шарів підключають його першим рядком: `%run nb_00_common`.
# 
# | Розділ | Що всередині | Коли змінювати |
# |---|---|---|
# | **A. Налаштування** | джерела (5 CSV), бренди, країни, категорії, правила категоризації, курси, пороги DQ | новий ресторан, нова категорія, позиція не в тій категорії |
# | **B. Функції** | розбір ціни / КБЖВ / грамовки / назв, шляхи OneLake, запис Delta, журнал DQ | лише при зміні логіки |
# 
# Чому в одному місці: зміна (напр. новий ресторан) вноситься один раз, а не копіюється в кожен ноутбук.
# 
# ⚠️ Клітинки з позначкою `# @pure-python` не використовують Spark. Їх же виконує локальний тест
# `tests/test_parsing_local.py`, тому правила категорій можна перевірити без Fabric.

# MARKDOWN ********************

# ## A. Налаштування
# 
# Бізнес-налаштування змінюються тільки тут.

# CELL ********************

# @pure-python
# ---------------------------------------------------------------------------
# 1. Інфраструктура
# ---------------------------------------------------------------------------
PROJECT_NAME = "FastFood Menu Analytics"

# Назви Lakehouse у workspace. Шлях до них ноутбуки визначають автоматично за назвою,
# тому однаковий код працює і в Dev, і в Prod workspace.
LAKEHOUSES = {
    "bronze": "lh_bronze",
    "silver": "lh_silver",
    "gold":   "lh_gold",
}

# True, якщо при створенні Lakehouse була увімкнена галочка "Lakehouse schemas" (рекомендовано).
# Тоді таблиці лежать у Tables/dbo/<table>. Якщо галочку зняли, поставте False.
LAKEHOUSE_SCHEMAS_ENABLED = True
DEFAULT_SCHEMA = "dbo"

# Папки у lh_bronze → Files
LANDING_INBOX   = "landing/inbox"      # сюди кладете нові CSV
LANDING_ARCHIVE = "landing/archive"    # сюди ноутбук переносить оброблені файли: archive/<source_id>/<date>/

TIMEZONE = "Europe/Kyiv"               # для визначення "сьогоднішньої" дати знімка

# Очікуваний заголовок CSV. Якщо джерело змінить формат, Bronze впаде з помилкою, а не завантажить сміття.
EXPECTED_CSV_HEADER = ["Страва", "Ціна", "КБЖВ", "Грамовка"]
RAW_COLUMNS         = ["item_name_raw", "price_raw", "nutrition_raw", "weight_raw"]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# @pure-python
# ---------------------------------------------------------------------------
# 2. Джерела даних (1 рядок = 1 CSV-файл = 1 bronze-таблиця brz_<source_id>_menu)
# ---------------------------------------------------------------------------
SOURCES = [
    {"source_id": "dominos_ua", "file_name": "Dominos_Ukraine.csv",    "brand": "Domino's",    "country": "UA", "required": True},
    {"source_id": "kfc_ua",     "file_name": "KFC_Ukraine.csv",        "brand": "KFC",         "country": "UA", "required": True},
    {"source_id": "dominos_pl", "file_name": "Dominos_Poland.csv",     "brand": "Domino's",    "country": "PL", "required": True},
    {"source_id": "bk_pl",      "file_name": "Burger_King_Poland.csv", "brand": "Burger King", "country": "PL", "required": True},
    {"source_id": "kfc_pl",     "file_name": "KFC_Poland.csv",         "brand": "KFC",         "country": "PL", "required": True},
]

BRANDS = {
    "Domino's":    {"brand_segment": "Піца",    "sort_order": 1},
    "KFC":         {"brand_segment": "Курка",   "sort_order": 2},
    "Burger King": {"brand_segment": "Бургери", "sort_order": 3},
}

COUNTRIES = {
    "UA": {"country_name": "Україна", "country_name_en": "Ukraine", "currency_code": "UAH", "sort_order": 1},
    "PL": {"country_name": "Польща",  "country_name_en": "Poland",  "currency_code": "PLN", "sort_order": 2},
}

# Валюти, у яких звіт може показувати ціни (перемикач у звіті)
DISPLAY_CURRENCIES = [
    {"currency_code": "EUR", "currency_name": "Євро",          "sort_order": 1},
    {"currency_code": "UAH", "currency_name": "Гривня",        "sort_order": 2},
    {"currency_code": "PLN", "currency_name": "Польський злотий", "sort_order": 3},
]
BASE_CURRENCY = "UAH"   # усі курси зберігаються як "скільки UAH за 1 одиницю валюти" (як у НБУ)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# @pure-python
# ---------------------------------------------------------------------------
# 3. Курси валют
# ---------------------------------------------------------------------------
# Основне джерело: публічне API НБУ (курс на дату знімка).
NBU_API_URL = "https://bank.gov.ua/NBUStatService/v1/statdirectory/exchange?valcode={currency}&date={yyyymmdd}&json"

# Запасний варіант, якщо API недоступне: вписати курс вручну.
# Формат: {"YYYY-MM-DD": {"PLN": 11.50, "EUR": 49.10}}  (UAH за 1 одиницю валюти)
FX_MANUAL_RATES = {}

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# @pure-python
# ---------------------------------------------------------------------------
# 4. Категорії (довідник для dim_category)
# ---------------------------------------------------------------------------
UNCATEGORIZED = "Не визначено"

CATEGORIES = [
    # category,             category_en,          category_group,  sort_order
    ("Піца",                "Pizza",              "Основні страви", 1),
    ("Бургери",             "Burgers",            "Основні страви", 2),
    ("Роли та твістери",    "Wraps",              "Основні страви", 3),
    ("Курка",               "Chicken",            "Основні страви", 4),
    ("Салати та боули",     "Salads & Bowls",     "Основні страви", 5),
    ("Сніданки",            "Breakfast",          "Основні страви", 6),
    ("Комбо та бакети",     "Combos & Buckets",   "Комбо",          7),
    ("Снеки та гарніри",    "Sides & Snacks",     "Доповнення",     8),
    ("Соуси",               "Sauces",             "Доповнення",     9),
    ("Десерти",             "Desserts",           "Десерти",        10),
    ("Холодні напої",       "Cold Drinks",        "Напої",          11),
    ("Кава та чай",         "Coffee & Tea",       "Напої",          12),
    (UNCATEGORIZED,         "Uncategorized",      "Інше",           99),
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# @pure-python
# ---------------------------------------------------------------------------
# 5. Правила категоризації
# ---------------------------------------------------------------------------
# Як працює: назва позиції переводиться в нижній регістр, далі правила перевіряються за зростанням priority.
# Перше правило, що спрацювало, визначає категорію. brand/country = "*" означає "для всіх".
# pattern — регулярний вираз (Python re.search) по назві в НИЖНЬОМУ регістрі.
#
# Порядок важливий: вузькі винятки йдуть першими (напр. "Kubełek Frytek" — це гарнір, а не бакет;
# "Churros Burger" — десерт, а не бургер).
CATEGORY_RULES = [
    # id,  priority, brand,      country, pattern,                                                                category
    ("R010", 10, "*",          "*",  r"kubełek frytek|kubełek onion rings|бакет фрі",                         "Снеки та гарніри"),
    ("R015", 15, "*",          "*",  r"морозиво|чизкейк|захер|сіннамон|мафін|пиріжок|gofry|lava cake|churros|"
                                     r"sweet rolls|kitkat|ice cream|lody|pancakes",                            "Десерти"),
    ("R020", 20, "*",          "*",  r"меню|menu|zestaw|big box|бакет|kubełek|комбо|box z frytkami|\+ напій",           "Комбо та бакети"),
    ("R030", 30, "*",          "*",  r"^sos |соус|^ketchup|діп",                                               "Соуси"),
    ("R035", 35, "*",          "*",  r"піца|pizza",                                                            "Піца"),
    # У Domino's Polska піци названі без слова "pizza", тому перелічуємо їх явно (тільки для цього бренду й країни).
    ("R036", 36, "Domino's",   "PL", r"^(margherita|pepperoni|new yorker|capricciosa|hawajska|carbonara|farmhouse|"
                                     r"diavola|codzienna|korean chicken bbq$|teriyaki chicken$|chicken tikka masala|"
                                     r"vegetariana|veggie supreme|vesuvio|american grilled chicken|bbq bacon burger|"
                                     r"bbq lovers|extravaganzza|4 cheese|meat lovers|bbq chicken & bacon|chicken feast)",
                                                                                                               "Піца"),
    ("R040", 40, "*",          "*",  r"breakfast|каша",                                                        "Сніданки"),
    ("R045", 45, "*",          "*",  r"coca-cola|sprite|pepsi|7up|7 up|mirinda|schweppes|galicia|lipton|sok toma|"
                                     r"woda|lemoniada|нектар|молока|бабл ті|bubble tea|shake|шейк|\blassi\b",       "Холодні напої"),
    ("R050", 50, "*",          "*",  r"капучино|лате|американо|еспресо|чай",                                   "Кава та чай"),
    ("R060", 60, "*",          "*",  r"салат|bowl|lunchbox|ryż i bites",                                       "Салати та боули"),
    ("R070", 70, "*",          "*",  r"фрі|frytki|fries|картопл|хлібці|cheesy bread|pieczywo|onion rings|coleslaw|"
                                     r"kukurydza|doritos|байтс|zapiekanka|плацинда",                           "Снеки та гарніри"),
    ("R080", 80, "*",          "*",  r"бургер|burger|whopper|king|джуніор|longer|^steakhouse$|lord pepper|"
                                     r"^crispy chicken$|grander|zinger",                                       "Бургери"),
    ("R090", 90, "*",          "*",  r"твістер|twister|wrapper|qurrito|pocket|буріто|itwist|боксмайстер",      "Роли та твістери"),
    ("R100", 100, "*",         "*",  r"крил|стріпс|нагетс|ніжк|котлет|wings|strips|nuggets|bites|popcorn chicken|"
                                     r"kurczak|tenders",                                                       "Курка"),
]

# Прапорці (по назві в нижньому регістрі)
SPICY_PATTERN = r"гостр|spicy|\bhot\b|\bхот\b|діабло|diavola|vesuvio|habanero|халапеньо|zinger"
NEW_PATTERN   = r"(^|\s)NEW(\s|$)"         # регістр важливий: "NEW" так, "New Yorker" ні
COMBO_CATEGORY = "Комбо та бакети"
# Кількість штук рахуємо тільки для цих категорій (щоб "4 Cheese" не став 4 штуками)
PIECES_CATEGORIES = ["Курка", "Комбо та бакети"]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# @pure-python
# ---------------------------------------------------------------------------
# 6. Data Quality: пороги
# ---------------------------------------------------------------------------
DQ_KCAL_MAX_PER_100G        = 900     # більше фізично неможливо (чистий жир ≈ 900)
DQ_MACRO_ENERGY_TOLERANCE   = 0.25    # |4·Б + 9·Ж + 4·В − ккал| / ккал > 25% → попередження
DQ_MAX_QUARANTINE_SHARE     = 0.10    # якщо в карантин пішло >10% рядків джерела → помилка, pipeline зупиняється

# Календар для dim_date
DIM_DATE_START = "2025-01-01"
DIM_DATE_END   = "2030-12-31"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print(f"✔ налаштування: {len(SOURCES)} джерел, {len(CATEGORIES)} категорій, {len(CATEGORY_RULES)} правил")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ---
# ## B. Спільні функції
# 
# **Що це:** функції, якими користуються ноутбуки bronze, silver і gold.
# 
# Розділи:
# 1. **Парсинг (чистий Python):** розбір ціни, КБЖВ, грамовки, назв і категорій. Ті самі функції проганяє
#    локальний тест `tests/test_parsing_local.py`, тому логіку можна перевірити без Fabric.
# 2. **Шляхи OneLake:** знаходять Lakehouse за назвою, тому код не залежить від ID і працює в Dev і в Prod.
# 3. **Читання й запис Delta:** ідемпотентний запис (повторний запуск за ту саму дату перезаписує, а не дублює).
# 4. **Data Quality:** запис результатів перевірок у `lh_gold.audit_dq_log`.
# 
# Чому парсинг через Python UDF, а не нативні Spark-функції: даних сотні рядків, тому продуктивність не важлива,
# а важлива тестованість. Для мільйонів рядків ці функції варто переписати на `F.regexp_extract` тощо.

# CELL ********************

# @pure-python
import re
import unicodedata

NA_TOKENS = {"", "н.д.", "н/д", "нд", "-", "n/a", "na", "null", "none"}
_NUM_RE = re.compile(r"(\d+(?:[.,]\d+)?)")


def _is_na(value):
    return value is None or str(value).strip().lower() in NA_TOKENS


def _to_float(text):
    return float(text.replace(",", "."))


# --- Ціна ------------------------------------------------------------------
def parse_price(raw):
    """'від 297 UAH' -> (297.0, 'UAH', True);  '58.98 PLN' -> (58.98, 'PLN', False)"""
    if _is_na(raw):
        return (None, None, False)
    s = re.sub(r"(?<=\d)[\s ]+(?=\d)", "", str(raw).strip())   # "1 299" -> "1299"
    num = _NUM_RE.search(s)
    cur = re.search(r"\b([A-Z]{3})\b", s)
    return (
        _to_float(num.group(1)) if num else None,
        cur.group(1) if cur else None,
        s.lower().startswith("від") or s.lower().startswith("from") or s.lower().startswith("od "),
    )


# --- КБЖВ ------------------------------------------------------------------
def parse_nutrition(raw):
    """'245.7/10/10.9/26.1' -> (245.7, 10.0, 10.9, 26.1);  'н.д.' -> None. Значення на 100 г."""
    if _is_na(raw):
        return (None, None, None, None)
    parts = [p.strip() for p in str(raw).split("/")]
    if len(parts) != 4:
        return (None, None, None, None)
    out = []
    for p in parts:
        if _is_na(p):
            out.append(None)
        else:
            m = _NUM_RE.fullmatch(p)
            out.append(_to_float(m.group(1)) if m else None)
    return tuple(out)


# --- Грамовка --------------------------------------------------------------
def parse_weight(raw):
    """'530 г' -> (530.0, None, False);  '330 мл' -> (None, 330.0, False);  'від 290 г' -> (290.0, None, True)"""
    if _is_na(raw):
        return (None, None, False)
    s = str(raw).strip().lower()
    is_from = s.startswith("від")
    num = _NUM_RE.search(s)
    if not num:
        return (None, None, is_from)
    value = _to_float(num.group(1))
    unit = s[num.end():].strip().rstrip(".")
    if unit in ("г", "гр", "g"):
        return (value, None, is_from)
    if unit in ("кг", "kg"):
        return (value * 1000, None, is_from)
    if unit in ("мл", "ml"):
        return (None, value, is_from)
    if unit in ("л", "l"):
        return (None, value * 1000, is_from)
    return (None, None, is_from)


# --- Назви -----------------------------------------------------------------
# Латинські літери, які виглядають як кириличні (і навпаки). У KFC UA трапляються "CОУС" (латинська C),
# "ГOСТРИЙ" (латинська O), "ОРИГIНАЛЬНИЙ" (латинська I). Через це не працюють пошук, фільтри й категорії.
_LAT2CYR = str.maketrans("ABCEHIKMOPTXaceiopxy", "АВСЕНІКМОРТХасеіорху")
_CYR2LAT = str.maketrans("АВСЕНІКМОРТХасеіорху", "ABCEHIKMOPTXaceiopxy")


def _is_cyr(ch):
    return "Ѐ" <= ch <= "ӿ"


def fix_homoglyphs(text):
    """Вирівнює алфавіт у кожному слові за більшістю літер. Повертає (текст, чи були виправлення)."""
    if text is None:
        return (None, False)
    changed = False

    def _fix(m):
        nonlocal changed
        word = m.group(0)
        cyr = sum(_is_cyr(c) for c in word)
        lat = sum(c.isascii() for c in word)
        if cyr and lat:
            fixed = word.translate(_LAT2CYR if cyr >= lat else _CYR2LAT)
            if fixed != word:
                changed = True
            return fixed
        return word

    return (re.sub(r"[^\W\d_]+", _fix, text), changed)


def clean_item_name(raw):
    """
    -> (item_name, variant, is_new, had_homoglyph_fix)
    'Піца Діабло (стандартна, пухке тісто, без борта)' -> ('Піца Діабло', 'стандартна, пухке тісто, без борта', False, False)
    'ШЕФБУРГЕР ГОСТРИЙ NEW' -> ('Шефбургер гострий', None, True, False)
    """
    if _is_na(raw):
        return (None, None, False, False)
    s = unicodedata.normalize("NFC", str(raw))
    s = re.sub(r"\s+", " ", s.replace(" ", " ")).strip()
    s, had_fix = fix_homoglyphs(s)

    variant = None
    m = re.search(r"\s*\(([^()]*)\)\s*$", s)
    if m:
        variant = m.group(1).strip()
        s = s[: m.start()].strip()

    is_new = re.search(r"(^|\s)NEW(\s|$)", s) is not None
    if is_new:
        s = re.sub(r"(^|\s)NEW(?=\s|$)", " ", s)
        s = re.sub(r"\s+", " ", s).strip()

    letters = [c for c in s if c.isalpha()]
    if letters and all(c.isupper() for c in letters) and len(letters) > 3:   # "КАРТОПЛЯ ФРІ" -> "Картопля фрі"
        s = s[0].upper() + s[1:].lower()
    return (s, variant, is_new, had_fix)


# --- Категорії та прапорці --------------------------------------------------
_COMPILED_RULES = None


def _rules():
    global _COMPILED_RULES
    if _COMPILED_RULES is None:
        _COMPILED_RULES = [
            (rid, prio, brand, country, re.compile(pattern), category)
            for (rid, prio, brand, country, pattern, category) in sorted(CATEGORY_RULES, key=lambda r: r[1])
        ]
    return _COMPILED_RULES


def categorize(item_name, brand, country):
    """-> (category, rule_id). Перше правило за priority, що спрацювало. Нічого не спрацювало -> UNCATEGORIZED."""
    if item_name is None:
        return (UNCATEGORIZED, None)
    name_lc = item_name.lower()
    for rid, _prio, r_brand, r_country, rx, category in _rules():
        if r_brand not in ("*", brand) or r_country not in ("*", country):
            continue
        if rx.search(name_lc):
            return (category, rid)
    return (UNCATEGORIZED, None)


def is_spicy(item_name):
    return bool(item_name) and re.search(SPICY_PATTERN, item_name.lower()) is not None


def parse_pieces(item_name, category):
    """Кількість штук у порції ('8 гострих крил' -> 8, 'Hot Wings 5 szt.' -> 5). Лише для PIECES_CATEGORIES."""
    if not item_name or category not in PIECES_CATEGORIES:
        return None
    s = item_name.lower()
    for pattern in (
        r"(\d+)\s*(?:szt|шт)\b",
        r"^(\d+)\s+\D",
        r"(\d+)\s+(?:hot wings|strips|гостр\w*\s+крил|стріпс|нагетс|ніж)",
    ):
        m = re.search(pattern, s)
        if m:
            return int(m.group(1))
    return None


def parse_menu_row(item_name_raw, price_raw, nutrition_raw, weight_raw, brand, country):
    """Повний розбір одного рядка меню. Повертає dict; на ньому побудована Spark-UDF parse_menu_udf."""
    item_name, variant, is_new, had_fix = clean_item_name(item_name_raw)
    price, currency, is_price_from = parse_price(price_raw)
    kcal, protein, fat, carbs = parse_nutrition(nutrition_raw)
    weight_g, volume_ml, is_weight_from = parse_weight(weight_raw)
    category, rule_id = categorize(item_name, brand, country)
    return {
        "item_name": item_name,
        "variant": variant,
        "is_new": is_new,
        "had_homoglyph_fix": had_fix,
        "price_local": price,
        "currency_code": currency,
        "is_price_from": is_price_from,
        "kcal_100g": kcal,
        "protein_100g": protein,
        "fat_100g": fat,
        "carbs_100g": carbs,
        "weight_g": weight_g,
        "volume_ml": volume_ml,
        "is_weight_from": is_weight_from,
        "category": category,
        "category_rule_id": rule_id,
        "is_combo": category == COMBO_CATEGORY,
        "is_spicy": is_spicy(item_name),
        "pieces": parse_pieces(item_name, category),
    }

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------------
# Spark-частина (у Fabric). Нижче вже використовується spark / notebookutils.
# ---------------------------------------------------------------------------
from datetime import datetime
from zoneinfo import ZoneInfo
import uuid

from pyspark.sql import functions as F
from pyspark.sql import types as T
from delta.tables import DeltaTable

# Схема результату parse_menu_row → Spark struct
PARSED_SCHEMA = T.StructType([
    T.StructField("item_name", T.StringType()),
    T.StructField("variant", T.StringType()),
    T.StructField("is_new", T.BooleanType()),
    T.StructField("had_homoglyph_fix", T.BooleanType()),
    T.StructField("price_local", T.DoubleType()),
    T.StructField("currency_code", T.StringType()),
    T.StructField("is_price_from", T.BooleanType()),
    T.StructField("kcal_100g", T.DoubleType()),
    T.StructField("protein_100g", T.DoubleType()),
    T.StructField("fat_100g", T.DoubleType()),
    T.StructField("carbs_100g", T.DoubleType()),
    T.StructField("weight_g", T.DoubleType()),
    T.StructField("volume_ml", T.DoubleType()),
    T.StructField("is_weight_from", T.BooleanType()),
    T.StructField("category", T.StringType()),
    T.StructField("category_rule_id", T.StringType()),
    T.StructField("is_combo", T.BooleanType()),
    T.StructField("is_spicy", T.BooleanType()),
    T.StructField("pieces", T.IntegerType()),
])

parse_menu_udf = F.udf(parse_menu_row, PARSED_SCHEMA)

# V-Order: оптимізація parquet під Direct Lake / Power BI (для gold критично, для решти не шкодить)
spark.conf.set("spark.sql.parquet.vorder.default", "true")
spark.conf.set("spark.sql.parquet.vorder.enabled", "true")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------------
# Параметри запуску
# ---------------------------------------------------------------------------
def resolve_snapshot_date(value=None):
    """Дата знімка 'YYYY-MM-DD'. Порожньо → сьогодні за Києвом. Pipeline передає параметр snapshot_date."""
    if value is None or str(value).strip() == "":
        return datetime.now(ZoneInfo(TIMEZONE)).strftime("%Y-%m-%d")
    return datetime.strptime(str(value).strip(), "%Y-%m-%d").strftime("%Y-%m-%d")


def new_run_id():
    return str(uuid.uuid4())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------------
# Шляхи OneLake
# ---------------------------------------------------------------------------
_LH_ROOT_CACHE = {}


def _field(obj, key):
    try:
        return obj[key]
    except Exception:
        return getattr(obj, key)


def lakehouse_root(layer):
    """abfss://<workspaceId>@onelake.dfs.fabric.microsoft.com/<lakehouseId> для шару 'bronze' | 'silver' | 'gold'."""
    if layer not in _LH_ROOT_CACHE:
        name = LAKEHOUSES[layer]
        ws_id = notebookutils.runtime.context["currentWorkspaceId"]
        try:
            lh = notebookutils.lakehouse.get(name)
        except Exception as e:
            raise RuntimeError(
                f"Lakehouse '{name}' не знайдено в поточному workspace. "
                f"Створіть його (гайд, крок 3) або виправте LAKEHOUSES у nb_00_common. Деталі: {e}"
            )
        _LH_ROOT_CACHE[layer] = f"abfss://{ws_id}@onelake.dfs.fabric.microsoft.com/{_field(lh, 'id')}"
    return _LH_ROOT_CACHE[layer]


def files_path(layer, relative=""):
    return f"{lakehouse_root(layer)}/Files/{relative}".rstrip("/")


def table_path(layer, table):
    schema = f"/{DEFAULT_SCHEMA}" if LAKEHOUSE_SCHEMAS_ENABLED else ""
    return f"{lakehouse_root(layer)}/Tables{schema}/{table}"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------------
# Читання / запис Delta
# ---------------------------------------------------------------------------
def table_exists(layer, table):
    return DeltaTable.isDeltaTable(spark, table_path(layer, table))


def read_table(layer, table):
    path = table_path(layer, table)
    if not DeltaTable.isDeltaTable(spark, path):
        raise RuntimeError(f"Таблиця {LAKEHOUSES[layer]}.{table} не існує. Спочатку запустіть попередній крок pipeline.")
    return spark.read.format("delta").load(path)


def write_full(df, layer, table):
    """Повний перезапис (довідники й виміри). Ідемпотентно."""
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true")
       .save(table_path(layer, table)))
    print(f"  ✔ {LAKEHOUSES[layer]}.{table}: перезаписано, {df.count()} рядків")


def write_snapshot(df, layer, table, predicate):
    """
    Перезапис лише одного "зрізу" (напр. _snapshot_date = '2026-12-05') через Delta replaceWhere.
    Повторний запуск за ту саму дату не дублює дані, а інші дати (історія) не зачіпаються.
    """
    path = table_path(layer, table)
    writer = df.write.format("delta").option("mergeSchema", "true")
    if DeltaTable.isDeltaTable(spark, path):
        writer.mode("overwrite").option("replaceWhere", predicate).save(path)
    else:
        writer.mode("overwrite").save(path)
    print(f"  ✔ {LAKEHOUSES[layer]}.{table}: записано зріз [{predicate}], {df.count()} рядків")


def append(df, layer, table):
    df.write.format("delta").mode("append").option("mergeSchema", "true").save(table_path(layer, table))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ---------------------------------------------------------------------------
# Data Quality
# ---------------------------------------------------------------------------
DQ_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()),
    T.StructField("run_ts", T.TimestampType()),
    T.StructField("snapshot_date", T.DateType()),
    T.StructField("layer", T.StringType()),
    T.StructField("check_name", T.StringType()),
    T.StructField("scope", T.StringType()),
    T.StructField("severity", T.StringType()),      # ERROR | WARN | INFO
    T.StructField("status", T.StringType()),        # PASS | FAIL
    T.StructField("failed_rows", T.LongType()),
    T.StructField("total_rows", T.LongType()),
    T.StructField("details", T.StringType()),
])


class DQRun:
    """Збирає результати перевірок і пише їх у lh_gold.audit_dq_log. ERROR + FAIL → виняток (pipeline зупиняється)."""

    def __init__(self, layer, snapshot_date):
        self.layer = layer
        self.snapshot_date = datetime.strptime(snapshot_date, "%Y-%m-%d").date()
        self.run_id = new_run_id()
        self.run_ts = datetime.now()
        self.results = []

    def check(self, check_name, failed_rows, total_rows=None, severity="ERROR", scope="all", details=""):
        status = "PASS" if (failed_rows or 0) == 0 else "FAIL"
        self.results.append((self.run_id, self.run_ts, self.snapshot_date, self.layer, check_name, scope,
                             severity, status, int(failed_rows or 0),
                             None if total_rows is None else int(total_rows), str(details)[:2000]))
        icon = "✅" if status == "PASS" else ("❌" if severity == "ERROR" else "⚠️" if severity == "WARN" else "ℹ️")
        print(f"{icon} [{severity:5}] {check_name:<38} {scope:<14} failed={failed_rows} total={total_rows} {details}")

    def metric(self, check_name, value, total_rows=None, scope="all", details=""):
        """Інформаційна метрика (завжди PASS), напр. % покриття КБЖВ."""
        self.results.append((self.run_id, self.run_ts, self.snapshot_date, self.layer, check_name, scope,
                             "INFO", "PASS", int(value or 0),
                             None if total_rows is None else int(total_rows), str(details)[:2000]))
        print(f"ℹ️ [INFO ] {check_name:<38} {scope:<14} value={value} total={total_rows} {details}")

    def finish(self):
        df = spark.createDataFrame(self.results, DQ_SCHEMA)
        append(df, "gold", "audit_dq_log")
        errors = [r for r in self.results if r[6] == "ERROR" and r[7] == "FAIL"]
        print(f"\nDQ-результати записано в {LAKEHOUSES['gold']}.audit_dq_log (run_id={self.run_id})")
        if errors:
            names = ", ".join(f"{r[4]}({r[5]})" for r in errors)
            raise Exception(f"❌ Data Quality: {len(errors)} критичних перевірок не пройдено: {names}. "
                            f"Pipeline зупинено, щоб у звіт не потрапили некоректні дані.")
        print("✅ Усі критичні перевірки пройдено.")


print("✔ nb_00_common завантажено: налаштування + функції")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
