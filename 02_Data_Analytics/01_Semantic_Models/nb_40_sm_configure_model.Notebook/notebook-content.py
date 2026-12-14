# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   }
# META }

# MARKDOWN ********************

# # nb_40_sm_configure_model — налаштування семантичної моделі `sm_fastfood_menu`
# 
# **Що це:** "семантична модель як код". Замість того щоб клацати в браузері 30 мір і 5 зв'язків,
# запускаєте цей ноутбук. Він ідемпотентний: можна запускати скільки завгодно разів, він приводить модель
# до описаного нижче стану (створює відсутнє, оновлює змінене).
# 
# **Модель створюється тут же:** якщо `sm_fastfood_menu` ще немає (перший запуск, нове середовище), крок 0
# створює її з `lh_gold` у режимі Direct Lake з таблицями
# `fact_menu_price, dim_brand, dim_country, dim_category, dim_menu_item, dim_date, dim_display_currency, measure_table, audit_dq_log`.
# Якщо модель уже є, крок 0 нічого не робить.
# 
# **Що робить:**
# 0. створює модель, якщо її ще немає;
# 1. зв'язки зіркової схеми (1:* , односторонні);
# 2. `measure_table` → `_Measures` (таблиця мір), усі міри з папками, описами, форматами;
# 3. ховає технічні колонки (ключі, службові поля), щоб замовник бачив лише потрібне;
# 4. сортування (місяці за номером, категорії за `sort_order`), вимикає автосуму для атрибутів;
# 5. описи таблиць (їх бачать користувачі та Copilot);
# 6. вимикає автооновлення Direct Lake (AutoSync) і оновлює модель.
# 
# **Коли запускається:** останній крок pipeline `pl_10_menu_load`, після обох DQ-шлагбаумів.
# Тож модель оновлюється лише перевіреними даними, а зміни мір у цьому ноутбуці потрапляють у модель з наступним завантаженням.
# Можна запускати й вручну (**Run all**) після зміни мір.
# 
# **Чому AutoSync вимкнено:** інакше Direct Lake підхоплює нові Delta-файли одразу, навіть посеред завантаження,
# і користувачі можуть побачити напівзавантажені дані. Тепер модель бачить нові дані тільки після кроку 6.
# 
# **У pipeline** `%pip install` працює лише з базовим параметром `_inlineInstallationEnabled = true` (він уже задано в `pl_10_menu_load`).
# 
# Бібліотека: [semantic-link-labs](https://github.com/microsoft/semantic-link-labs) (офіційний open-source від Microsoft).


# CELL ********************

%pip install -q semantic-link-labs

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

SEMANTIC_MODEL = "sm_fastfood_menu"
WORKSPACE = None          # None = поточний workspace

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Крок 0. Створити модель, якщо її ще немає (перший запуск у новому середовищі)
import sempy.fabric as fabric
from sempy_labs.directlake import generate_direct_lake_semantic_model

GOLD_LAKEHOUSE = "lh_gold"
MODEL_TABLES = ["fact_menu_price", "dim_brand", "dim_country", "dim_category", "dim_menu_item",
                "dim_date", "dim_display_currency", "measure_table", "audit_dq_log"]

if SEMANTIC_MODEL in set(fabric.list_datasets(workspace=WORKSPACE)["Dataset Name"]):
    print(f"✔ модель {SEMANTIC_MODEL} уже існує")
else:
    # lh_gold створено зі схемами, тому таблиці вказуються як dbo.<таблиця>
    generate_direct_lake_semantic_model(dataset=SEMANTIC_MODEL, tables=[f"dbo.{t}" for t in MODEL_TABLES],
                                        source=GOLD_LAKEHOUSE, source_type="Lakehouse",
                                        workspace=WORKSPACE, refresh=True)
    print(f"✔ створено модель {SEMANTIC_MODEL} (Direct Lake на {GOLD_LAKEHOUSE})")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# @pure-python
# ---------------------------------------------------------------------------
# Опис моделі (єдине джерело правди; з цього ж списку згенеровано docs і measures.dax)
# ---------------------------------------------------------------------------
FACT = "fact_menu_price"
MEASURE_TABLE_SOURCE, MEASURE_TABLE = "measure_table", "_Measures"

RELATIONSHIPS = [
    # from (many)                 to (one)
    (FACT, "item_key",     "dim_menu_item", "item_key"),
    (FACT, "brand_key",    "dim_brand",     "brand_key"),
    (FACT, "country_key",  "dim_country",   "country_key"),
    (FACT, "category_key", "dim_category",  "category_key"),
    (FACT, "date_key",     "dim_date",      "date_key"),
]

HIDDEN_COLUMNS = {
    FACT: ["item_key", "brand_key", "country_key", "category_key", "date_key", "price_local", "fx_rate_to_uah",
           "price_uah", "price_eur", "price_pln", "weight_g", "volume_ml", "has_weight", "kcal_100g", "protein_100g",
           "fat_100g", "carbs_100g", "has_nutrition", "kcal_item", "protein_item_g", "pieces", "_loaded_at"],
    "dim_menu_item": ["item_key", "brand_name", "country_code", "category"],
    "dim_brand": ["brand_key", "sort_order"],
    "dim_country": ["country_key", "sort_order"],
    "dim_category": ["category_key", "sort_order"],
    "dim_date": ["date_key"],
    "dim_display_currency": ["sort_order"],
    MEASURE_TABLE: ["dummy"],
    "audit_dq_log": ["run_id"],
}

SORT_BY = [  # (table, column, sort_by_column)
    ("dim_brand", "brand_name", "sort_order"),
    ("dim_country", "country_name", "sort_order"),
    ("dim_category", "category", "sort_order"),
    ("dim_date", "month_name", "month"),
    ("dim_display_currency", "currency_code", "sort_order"),
    ("dim_display_currency", "currency_name", "sort_order"),
]

TABLE_DESCRIPTIONS = {
    FACT: "Ціни меню: 1 рядок = 1 позиція × бренд × країна × дата знімка. Ціни в UAH/EUR/PLN за курсом НБУ на дату знімка.",
    "dim_menu_item": "Позиції меню: очищена назва, варіант, прапорці комбо/гостре/новинка, активність.",
    "dim_brand": "Бренди та їх сегмент.",
    "dim_country": "Країни та локальна валюта.",
    "dim_category": "Категорії страв (визначаються правилами CATEGORY_RULES у nb_00_common).",
    "dim_date": "Календар. is_latest_snapshot = TRUE: останній завантажений знімок меню.",
    "dim_display_currency": "Перемикач валюти для мір з ціною (без зв'язків). Нічого не вибрано = EUR.",
    "audit_dq_log": "Журнал перевірок якості даних кожного запуску pipeline.",
    MEASURE_TABLE: "Усі міри моделі.",
}

CUR = '"#,0.00 """ & [Selected Currency] & """"'     # динамічний формат: 12,34 "EUR"


def _by_cur(agg):
    return (f'SWITCH ( [Selected Currency], "UAH", {agg}(fact_menu_price[price_uah]), '
            f'"PLN", {agg}(fact_menu_price[price_pln]), {agg}(fact_menu_price[price_eur]) )')


# (name, folder, expression, format_string, dynamic_format_expression, description)
MEASURES = [
    # --- Технічні
    ("Selected Currency", "0. Службові",
     'SELECTEDVALUE ( dim_display_currency[currency_code], "EUR" )', None, None,
     "Валюта, вибрана в слайсері dim_display_currency. За замовчуванням EUR."),
    ("Latest Snapshot Date", "0. Службові",
     "CALCULATE ( MAX ( dim_date[date] ), REMOVEFILTERS ( dim_date ), dim_date[is_latest_snapshot] = TRUE () )",
     "dd.MM.yyyy", None, "Дата останнього завантаженого знімка меню."),
    ("Data As Of Label", "0. Службові",
     '"Дані станом на " & FORMAT ( [Latest Snapshot Date], "dd.MM.yyyy" ) & " · ціни в " & [Selected Currency]',
     None, None, "Підпис для заголовка звіту."),

    # --- Асортимент
    ("Items Count", "1. Асортимент", "COUNTROWS ( fact_menu_price )", "#,0", None,
     "Кількість позицій меню в поточному контексті."),
    ("Combo Share %", "1. Асортимент",
     "DIVIDE ( CALCULATE ( [Items Count], dim_menu_item[is_combo] = TRUE () ) + 0, [Items Count] )", "0.0%", None,
     "Частка комбо/бакетів у меню."),
    ("Spicy Items", "1. Асортимент", "CALCULATE ( [Items Count], dim_menu_item[is_spicy] = TRUE () )", "#,0", None,
     "Кількість гострих позицій."),
    ("New Items", "1. Асортимент", "CALCULATE ( [Items Count], dim_menu_item[is_new] = TRUE () )", "#,0", None,
     "Кількість позицій з позначкою NEW."),

    # --- Ціни
    ("Avg Price", "2. Ціни", f"DIVIDE ( {_by_cur('SUM')}, [Items Count] )", "#,0.00", CUR,
     "Середня ціна позиції у вибраній валюті."),
    ("Median Price", "2. Ціни", _by_cur("MEDIAN"), "#,0.00", CUR,
     "Медіанна ціна (стійка до дорогих бакетів)."),
    ("Min Price", "2. Ціни", _by_cur("MIN"), "#,0.00", CUR, "Мінімальна ціна."),
    ("Max Price", "2. Ціни", _by_cur("MAX"), "#,0.00", CUR, "Максимальна ціна."),
    ("Avg Price EUR", "2. Ціни", "AVERAGE ( fact_menu_price[price_eur] )", '#,0.00 "EUR"', None,
     "Середня ціна завжди в EUR (для порівняння країн незалежно від перемикача)."),
    ("Price Index vs Market %", "2. Ціни",
     "VAR _own = [Avg Price EUR]\n"
     "VAR _market = CALCULATE ( [Avg Price EUR], REMOVEFILTERS ( dim_brand ), REMOVEFILTERS ( dim_menu_item ) )\n"
     "RETURN IF ( NOT ISBLANK ( _own ), DIVIDE ( _own, _market ) - 1 )",
     "+0.0%;-0.0%;0.0%", None,
     "На скільки бренд дорожчий (+) чи дешевший (−) за середнє всіх брендів у тій самій країні/категорії."),
    ("UA vs PL Price Gap %", "2. Ціни",
     'VAR _ua = CALCULATE ( [Avg Price EUR], dim_country[country_code] = "UA" )\n'
     'VAR _pl = CALCULATE ( [Avg Price EUR], dim_country[country_code] = "PL" )\n'
     "RETURN IF ( NOT ISBLANK ( _ua ) && NOT ISBLANK ( _pl ), DIVIDE ( _ua - _pl, _pl ) )",
     "+0.0%;-0.0%;0.0%", None,
     "Різниця середньої ціни в EUR: Україна відносно Польщі. Мінус = в Україні дешевше. "
     "Порівнюються набори позицій, а не ідентичні страви; дивіться в розрізі бренду й категорії."),
    ("Price From Share %", "2. Ціни",
     "DIVIDE ( CALCULATE ( [Items Count], fact_menu_price[is_price_from] = TRUE () ) + 0, [Items Count] )", "0.0%", None,
     "Частка цін з позначкою 'від' (мінімальна ціна)."),

    # --- Цінність за гроші
    ("Price per 100 g", "3. Цінність",
     "VAR _cur = [Selected Currency]\n"
     "VAR _t = FILTER ( fact_menu_price, fact_menu_price[has_weight] && NOT fact_menu_price[is_weight_from] )\n"
     "VAR _price = SUMX ( _t, SWITCH ( _cur, \"UAH\", fact_menu_price[price_uah], \"PLN\", fact_menu_price[price_pln], fact_menu_price[price_eur] ) )\n"
     "RETURN DIVIDE ( _price, SUMX ( _t, fact_menu_price[weight_g] ) ) * 100",
     "#,0.00", CUR,
     "Ціна за 100 г (зважена: сума цін / сума ваги). Лише позиції з точною вагою в грамах."),
    ("Price per Piece", "3. Цінність",
     "VAR _cur = [Selected Currency]\n"
     "VAR _t = FILTER ( fact_menu_price, NOT ISBLANK ( fact_menu_price[pieces] ) )\n"
     "VAR _price = SUMX ( _t, SWITCH ( _cur, \"UAH\", fact_menu_price[price_uah], \"PLN\", fact_menu_price[price_pln], fact_menu_price[price_eur] ) )\n"
     "RETURN DIVIDE ( _price, SUMX ( _t, fact_menu_price[pieces] ) )",
     "#,0.00", CUR, "Ціна за 1 штуку (крило, стріпс, нагетс, ніжка). Для курки та бакетів."),
    ("Kcal per 1 EUR", "3. Цінність",
     "VAR _t = FILTER ( fact_menu_price, NOT ISBLANK ( fact_menu_price[kcal_item] ) )\n"
     "RETURN DIVIDE ( SUMX ( _t, fact_menu_price[kcal_item] ), SUMX ( _t, fact_menu_price[price_eur] ) )",
     "#,0", None, "Скільки ккал отримуєте за 1 EUR (позиції з відомими ккал і вагою)."),
    ("Protein g per 10 EUR", "3. Цінність",
     "VAR _t = FILTER ( fact_menu_price, NOT ISBLANK ( fact_menu_price[protein_item_g] ) )\n"
     "RETURN DIVIDE ( SUMX ( _t, fact_menu_price[protein_item_g] ), SUMX ( _t, fact_menu_price[price_eur] ) ) * 10",
     "#,0.0", None, "Скільки грамів білка отримуєте за 10 EUR."),

    # --- Харчова цінність
    ("Avg Kcal per 100 g", "4. Харчова цінність", "AVERAGE ( fact_menu_price[kcal_100g] )", "#,0", None,
     "Середня калорійність на 100 г (лише позиції з даними)."),
    ("Avg Protein per 100 g", "4. Харчова цінність", "AVERAGE ( fact_menu_price[protein_100g] )", "#,0.0", None, "Білки, г/100 г."),
    ("Avg Fat per 100 g", "4. Харчова цінність", "AVERAGE ( fact_menu_price[fat_100g] )", "#,0.0", None, "Жири, г/100 г."),
    ("Avg Carbs per 100 g", "4. Харчова цінність", "AVERAGE ( fact_menu_price[carbs_100g] )", "#,0.0", None, "Вуглеводи, г/100 г."),
    ("Nutrition Coverage %", "4. Харчова цінність",
     "DIVIDE ( CALCULATE ( [Items Count], fact_menu_price[has_nutrition] = TRUE () ) + 0, [Items Count] )", "0%", None,
     "Частка позицій, для яких бренд публікує калорійність."),
    ("Weight Coverage %", "4. Харчова цінність",
     "DIVIDE ( CALCULATE ( [Items Count], fact_menu_price[has_weight] = TRUE () ) + 0, [Items Count] )", "0%", None,
     "Частка позицій з відомою вагою в грамах."),

    # --- Якість даних
    ("DQ Errors (last run)", "5. Якість даних",
     "VAR _t = FILTER ( audit_dq_log, audit_dq_log[run_ts] = CALCULATE ( MAX ( audit_dq_log[run_ts] ), ALLEXCEPT ( audit_dq_log, audit_dq_log[layer] ) ) )\n"
     "RETURN COUNTROWS ( FILTER ( _t, audit_dq_log[status] = \"FAIL\" && audit_dq_log[severity] = \"ERROR\" ) ) + 0",
     "#,0", None, "Критичні помилки в останньому запуску кожного шару (silver, gold)."),
    ("DQ Warnings (last run)", "5. Якість даних",
     "VAR _t = FILTER ( audit_dq_log, audit_dq_log[run_ts] = CALCULATE ( MAX ( audit_dq_log[run_ts] ), ALLEXCEPT ( audit_dq_log, audit_dq_log[layer] ) ) )\n"
     "RETURN COUNTROWS ( FILTER ( _t, audit_dq_log[status] = \"FAIL\" && audit_dq_log[severity] = \"WARN\" ) ) + 0",
     "#,0", None, "Попередження в останньому запуску кожного шару."),
    ("DQ Last Run", "5. Якість даних", "MAX ( audit_dq_log[run_ts] )", "dd.MM.yyyy HH:mm", None,
     "Час останньої перевірки якості даних."),
]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import sempy.fabric as fabric
from sempy_labs.tom import connect_semantic_model

with connect_semantic_model(dataset=SEMANTIC_MODEL, readonly=False, workspace=WORKSPACE) as tom:
    import Microsoft.AnalysisServices.Tabular as TOM
    model = tom.model

    # --- 0. Перевірка, що всі таблиці додані в модель
    if model.Tables.Find(MEASURE_TABLE) is None and model.Tables.Find(MEASURE_TABLE_SOURCE) is not None:
        model.Tables[MEASURE_TABLE_SOURCE].Name = MEASURE_TABLE
        print(f"✔ {MEASURE_TABLE_SOURCE} → {MEASURE_TABLE}")
    expected = {FACT, "dim_brand", "dim_country", "dim_category", "dim_menu_item", "dim_date",
                "dim_display_currency", MEASURE_TABLE, "audit_dq_log"}
    missing = [t for t in expected if model.Tables.Find(t) is None]
    if missing:
        raise RuntimeError(f"У моделі немає таблиць {missing}. Відкрийте модель → Edit tables → додайте їх з lh_gold.")

    # --- 1. Зв'язки
    existing = {(r.FromTable.Name, r.FromColumn.Name, r.ToTable.Name, r.ToColumn.Name) for r in model.Relationships}
    for ft, fc, tt, tc in RELATIONSHIPS:
        if (ft, fc, tt, tc) in existing:
            continue
        rel = TOM.SingleColumnRelationship()
        rel.Name = f"{ft}_{fc}__{tt}"
        rel.FromColumn = model.Tables[ft].Columns[fc]
        rel.ToColumn = model.Tables[tt].Columns[tc]
        rel.FromCardinality = TOM.RelationshipEndCardinality.Many
        rel.ToCardinality = TOM.RelationshipEndCardinality.One
        rel.CrossFilteringBehavior = TOM.CrossFilteringBehavior.OneDirection
        model.Relationships.Add(rel)
        print(f"✔ зв'язок {ft}[{fc}] → {tt}[{tc}]")

    # --- 2. Приховані колонки, автосума, сортування, описи
    none_agg = getattr(TOM.AggregateFunction, "None")
    for table in model.Tables:
        if table.Name in TABLE_DESCRIPTIONS:
            table.Description = TABLE_DESCRIPTIONS[table.Name]
        for col in table.Columns:
            if col.Type == TOM.ColumnType.RowNumber:
                continue
            col.IsHidden = col.Name in HIDDEN_COLUMNS.get(table.Name, [])
            if table.Name != FACT:
                col.SummarizeBy = none_agg          # атрибути вимірів не сумуються
    for t, c, by in SORT_BY:
        model.Tables[t].Columns[c].SortByColumn = model.Tables[t].Columns[by]

    # --- 3. Міри
    mt = model.Tables[MEASURE_TABLE]
    for name, folder, expr, fmt, dyn_fmt, desc in MEASURES:
        m = mt.Measures.Find(name)
        if m is None:
            m = TOM.Measure()
            m.Name = name
            mt.Measures.Add(m)
        m.Expression = expr
        m.DisplayFolder = folder
        m.Description = desc
        m.FormatString = None if dyn_fmt else fmt  # статичний і динамічний формат разом не допускаються
        if dyn_fmt:
            fsd = TOM.FormatStringDefinition()
            fsd.Expression = dyn_fmt
            m.FormatStringDefinition = fsd
        elif m.FormatStringDefinition is not None:
            m.FormatStringDefinition = None
    print(f"✔ мір: {len(MEASURES)}")

print("✔ Зміни збережено в моделі")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from sempy_labs import refresh_semantic_model
from sempy_labs.directlake import set_autosync

# Direct Lake не підхоплює нові дані сам: тільки цей refresh після DQ-шлагбаумів (див. опис угорі)
try:
    set_autosync(dataset=SEMANTIC_MODEL, workspace=WORKSPACE, enable=False)
except Exception as e:  # службовий API; якщо зміниться, вимкніть вручну: Settings моделі → Refresh → Keep your Direct Lake data up to date → Off
    print(f"⚠️ AutoSync не вимкнено автоматично: {e}")

refresh_semantic_model(dataset=SEMANTIC_MODEL, refresh_type="full", workspace=WORKSPACE)  # чекає завершення
print("✔ Модель оновлено")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Перевірка: виконати кілька мір прямо з ноутбука

# CELL ********************

fabric.evaluate_dax(SEMANTIC_MODEL, """
EVALUATE
SUMMARIZECOLUMNS (
    dim_brand[brand_name], dim_country[country_code],
    "Items", [Items Count],
    "Avg Price EUR", [Avg Price EUR],
    "Price per 100 g", [Price per 100 g],
    "Nutrition Coverage", [Nutrition Coverage %]
)
""", workspace=WORKSPACE)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
