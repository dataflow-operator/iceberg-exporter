# Дашборды и алерты

Пороги живут в Prometheus rules, не в экспортере: свежесть стриминговой таблицы и суточного батча разная. JSON дашбордов лежит в [deploy/grafana/dashboards/](../deploy/grafana/dashboards/), правила — в [deploy/prometheus/iceberg.rules.yaml](../deploy/prometheus/iceberg.rules.yaml). Имена серий и смысл кэша описаны в [metrics.md](metrics.md).

На всех дашбордах переменная `ref` по умолчанию `main`, чтобы feature-ветки не занимали top-N. Job target `up` называется `iceberg-exporter`.

Prometheus при конфликте с лейблом таргета переименовывает метрический `namespace` в `exported_namespace`. На серии `exported_namespace` — namespace Iceberg, `namespace` — namespace Kubernetes. Легенды и колонка списка показывают `exported_namespace`. В `row_id` дашборда настроек он тоже входит, иначе одно имя таблицы в разных namespace Iceberg склеивается в одну строку. Подписи переменных: `exported_namespace` — «namespace Iceberg», `namespace` — «namespace Kubernetes». Ссылка на дашборд одной таблицы передаёт оба лейбла: селектор фильтрует и тот, и другой.

Две recording rule должны совпадать с тем, как запущен процесс:

- `iceberg_rules:catalog_list_interval_seconds` — `vector(60)`. Для Nessie это интервал scrape: list заменён проверкой hash. Для каталога без revision сюда ставится `max(scrape interval, ListInterval)`.
- `iceberg_rules:manifest_refresh_interval_seconds` — `vector(3600)`, дефолт `metadata.DefaultRefreshInterval` (1 ч).

От них считаются `iceberg_rules:catalog_list_max_age_seconds` (три интервала) и `iceberg_rules:manifest_cache_fresh_seconds` (два интервала скана).

`iceberg_catalog_ref_head_age_seconds` на дашборде есть всегда. Алерт по нему молчит, пока для пары catalog и ref нет своей recording rule:

```yaml
- record: iceberg_rules:ref_head_max_age_seconds
  expr: (iceberg_catalog_ref_head_age_seconds{catalog="prod",ref="main"} * 0) + 3600
```

Включайте её только для ref, от которых ждут регулярные коммиты.

Коммиты за час — gauge новых hash, сброшенный на scrape. На графике `sum_over_time`, не `rate()`:

```promql
sum by (catalog, ref) (
  sum_over_time(iceberg_catalog_commits_since_scrape{catalog=~"$catalog",ref=~"$ref"}[1h])
)
```

Средний размер файла считается из snapshot summary:

```promql
iceberg_table_files_size_bytes / clamp_min(iceberg_table_data_files, 1)
```

File-level правила умножаются на возраст per-table кэша. Гистограмма и skew на каждом scrape приходят из памяти, поэтому `timestamp()` свежий скан от закэшированного не отличает.

## Каталог

Дашборд [iceberg-catalog.json](../deploy/grafana/dashboards/iceberg-catalog.json), uid `iceberg-catalog`, заголовок «Iceberg: каталог». Размеры файлов здесь не строятся. Ссылки ведут на пять сводок: namespace, свежесть, компакция, рост и профиль записи.

Панели:

- `iceberg_catalog_up` остаётся `stat` с порогом 1. Рядом `state-timeline` того же ряда за выбранное окно: полоса 0/1 заметнее линии у потолка
- возраст списка и возраст HEAD — `gauge`. Список красный от 180 с, это три интервала recording rule. У HEAD своего глобального порога нет, алерт по-прежнему opt-in
- очередь манифестов — `gauge` без красного нуля: ноль для неё не норма, живой диапазон около 100–250, жёлтый от 250. История остаётся `timeseries` «Очередь manifest entries»
- доля ошибок — `gauge`, красный от 0.05. Формула та же: `count by (exported_namespace, catalog, ref) (max by (exported_namespace, catalog, ref, namespace, table) (iceberg_table_scrape_error) == 1) / max by (exported_namespace, catalog, ref) (iceberg_tables)`
- table таблиц с `iceberg_table_scrape_error == 1`, лейбл `stage` сохраняется. Две ошибки на тысячи таблиц на доле выглядят как ноль
- коммиты за час через `sum_over_time` выше
- `iceberg_tables`, `iceberg_views`, `iceberg_namespaces`
- `iceberg_ref_tables_diverged` относительно base ref. Панель не удаляется

| Алерт | Severity | For | Условие |
| --- | --- | --- | --- |
| `IcebergCatalogDown` | page | 5m | `iceberg_catalog_up == 0` |
| `IcebergExporterDown` | page | 5m | `up{job="iceberg-exporter"} == 0` |
| `IcebergCatalogListStale` | page | — | `iceberg_catalog_list_age_seconds` больше `iceberg_rules:catalog_list_max_age_seconds`. Для Nessie это застрявшая проверка hash |
| `IcebergCatalogScrapeErrors` | page | 15m | число таблиц с `iceberg_table_scrape_error == 1` больше 5% от `iceberg_tables` на том же catalog и ref |
| `IcebergManifestQueueGrowing` | warning | 30m | `deriv(iceberg_exporter_manifest_queue[15m]) > 0`. File-level панели в этот момент отстают по свежести |
| `IcebergCatalogRefHeadStale` | warning | 15m | возраст HEAD больше `iceberg_rules:ref_head_max_age_seconds` той же пары catalog и ref. Без этой recording rule алерт молчит |

`IcebergCatalogListStale` без `for`: возраст уже сравнивается с тремя интервалами.

## Здоровье таблиц

Дашборд [iceberg-table-health.json](../deploy/grafana/dashboards/iceberg-table-health.json), uid `iceberg-table-health`, заголовок «Iceberg: здоровье таблиц». Сортировка `topk(20, ...)`, не график всех серий. `histogram_quantile` на этом дашборде нет. Перед `topk` и `count` серии одной таблицы схлопываются `max by (exported_namespace, catalog, ref, namespace, table)`, чтобы несколько scrape не рисовали её дважды. `ref` остаётся отдельной серией. Легенда top 20 — `{{exported_namespace}}.{{table}}`. Data link ведёт на `/d/iceberg-table` и передаёт `exported_namespace`, `catalog`, `ref`, `namespace` и `table`.

Top 20 рисуются `barchart` по instant-значению: возраст, records, files, байты, дельты, deletes, snapshots и metadata log почти не двигаются за двое суток, и линия их прячет. Доля format version, последняя operation и манифесты по `content` — `piechart`. Format version остаётся сторожем на появление v1.

Строка «Что чинить» — `stat` с фоном по порогу и короткие `table` на единицы рядов: snapshots > 1000, position deletes при пороге алерта, `scrape_error == 1`. Списки на сотни и тысячи строк здесь не строятся. Счётчики мелких файлов и перекоса ведут на компакцию, пустые таблицы и старше 30 суток — на свежесть. Ссылки дашборда передают `exported_namespace`, `catalog`, `ref` и время.

Панели:

- возраст snapshot: `topk(20, max by (exported_namespace, catalog, ref, namespace, table) (iceberg_table_snapshot_age_seconds))`
- records, data files, байты и их `delta(...[24h])`
- средний размер файла из формулы выше
- delete pressure: `iceberg_table_position_deletes / clamp_min(iceberg_table_records, 1)` и `iceberg_table_delete_files / clamp_min(iceberg_table_data_files, 1)`. Equality deletes — отдельная панель, универсального порога у них нет
- `iceberg_table_snapshots` и `iceberg_table_metadata_log_entries`
- `iceberg_table_manifests` по `content` и отдельно top 20 таблиц
- доля таблиц с `iceberg_table_format_version` 1, 2 и 3
- число таблиц по `operation`, где `iceberg_table_last_snapshot_info == 1`
- пустые таблицы: `count by (exported_namespace)` при `iceberg_table_has_snapshot == 0`. Полный список не выводится и не алертится
- непартиционированные: `topk(20, max by (exported_namespace, catalog, ref, namespace, table) (iceberg_table_files_size_bytes) and (max by (exported_namespace, catalog, ref, namespace, table) (iceberg_table_partition_fields) == 0))`
- `iceberg_ref_tables_diverged`. Для feature-веток расхождение ожидаемо, отдельного правила по умолчанию нет. Своё правило имеет смысл только на пару prod-ref, если такой процесс есть. Панель остаётся `timeseries`

| Алерт | Severity | For | Условие |
| --- | --- | --- | --- |
| `IcebergTableMetadataRetention` | warning | 1h | `iceberg_table_snapshots > 1000` или `iceberg_table_metadata_log_entries > 100`. Таблицы с `iceberg_table_has_snapshot == 0` исключены. Это признак, что `expire_snapshots` и rewrite metadata не бегут |
| `IcebergTablePositionDeletes` | warning | 24h | `iceberg_table_position_deletes / clamp_min(iceberg_table_records, 1) > 0.2` при `iceberg_table_records > 1000000`. Серия берётся из snapshot summary, возраст manifest-кэша на неё не влияет |

`iceberg_table_format_version == 1` остаётся списком на дашборде. Page-алерта на format version нет.

## Одна таблица

Дашборд [iceberg-table.json](../deploy/grafana/dashboards/iceberg-table.json), uid `iceberg-table`, заголовок «Iceberg: таблица». Переменные `exported_namespace`, `catalog`, `ref`, `namespace`, `table`. `exported_namespace` — namespace Iceberg, `namespace` — namespace Kubernetes. `ref` здесь одно значение.

Панели текущего состояния: records, data files, байты, возраст snapshot, партиции, манифесты, последняя operation, возраст кэша манифестов.

Временные ряды: records, data files, байты, средний размер файла, position deletes и equality deletes.

File-level блок подписан как кэш:

- bar gauge bucket-ов `iceberg_table_file_size_bytes` с границами 8 MiB, 32 MiB, 128 MiB, 512 MiB, 1 GiB и `+Inf`
- `histogram_quantile(0.5, ...)` и `histogram_quantile(0.95, ...)` только при `table="$table"`
- `iceberg_table_small_files_ratio`, `iceberg_table_partition_skew_ratio`, `iceberg_table_partition_bytes_max`
- `iceberg_table_delete_file_bytes`, когда delete-манифесты включены
- `iceberg_table_manifest_cache_age_seconds` рядом с этими панелями

| Алерт | Severity | For | Условие |
| --- | --- | --- | --- |
| `IcebergTableSmallFiles` | warning | 6h | `iceberg_table_small_files_ratio > 0.5` и `iceberg_table_data_files > 100`, пока `iceberg_table_manifest_cache_age_seconds` меньше `iceberg_rules:manifest_cache_fresh_seconds`. Порог 32 MiB зашит в расчёт серии |
| `IcebergTablePartitionSkew` | warning | 1h | `iceberg_table_partition_skew_ratio > 10` и `iceberg_table_partitions >= 10` при том же свежем кэше. На двух партициях ratio шумит и в правило не входит |
| `IcebergTableManifestCacheStale` | warning | 30m | `iceberg_table_manifest_cache_age_seconds` больше двух интервалов скана. Это алерт на экспортер: гистограмма и skew в это время продолжают отдаваться из памяти |

## Настройки таблиц

Дашборд [iceberg-namespace.json](../deploy/grafana/dashboards/iceberg-namespace.json), uid `iceberg-namespace`, заголовок «Iceberg: настройки таблиц». Переменные `exported_namespace`, `catalog`, `ref` и `namespace`. `exported_namespace` — namespace Iceberg и режет список таблиц. `namespace` — namespace Kubernetes, по умолчанию All: у таргета одно значение, и этот фильтр таблицы почти не разделяет. `row_id` собирается из catalog, ref, `exported_namespace`, `namespace` и table. Это список таблиц, а не график: размер, свойства записи и флаги.

Свойства читаются из metadata JSON. Пустая ячейка размера значит, что ключ не задан. Дефолт спецификации и сессионный конфиг движка на дашборд не попадают. Партиции, skew, доля мелких файлов и возраст кэша — file-level кэш.

Отдельных алертов по этим флагам нет. Цвет на дашборде:

- format version 1 — красный
- `merge-on-read` — жёлтый. Красный флаг, если при этом `position_deletes / records > 0.2` или `equality_deletes > 0`
- delete, update и merge все заданы и не совпадают — жёлтый флаг
- target file size задан и меньше 64 MiB или больше 1 GiB — красный
- row group меньше 8 MiB, больше 512 MiB или больше target file size — красный флаг
- средний файл меньше 25% target при `data_files > 100` — жёлтый
- `distribution_mode=none` при ненулевом числе полей spec — жёлтый
- `small_files_ratio > 0.5` при `data_files > 100` и skew `> 10` при `partitions >= 10` — красные флаги, те же пороги, что у warning-алертов file-level
- spec без полей и размер больше 100 GiB — жёлтый
- `iceberg_table_partitions > 10000` — жёлтый

Имя таблицы ведёт на дашборд одной таблицы. Панель пустых свойств записи не удаляется: `count()` целевого размера на профиле записи показывает, появился ли ключ.

## Сводки

У пяти дашбордов ниже общие переменные: `datasource`, `exported_namespace` (multi, All, подпись «namespace Iceberg»), `catalog`, `ref` по умолчанию `main`. Переменной Kubernetes `namespace` нет. Запросы агрегируют `count`, `sum` и `topk` по `exported_namespace`. `histogram_quantile` по каталогу не строится. Имя таблицы ведёт на `/d/iceberg-table`. Ссылки между досками передают `exported_namespace`, `catalog`, `ref` и время.

### Namespace

[iceberg-namespace-overview.json](../deploy/grafana/dashboards/iceberg-namespace-overview.json), uid `iceberg-namespace-overview`, заголовок «Iceberg: namespace».

`stat` с площадью: число namespace, таблиц, байты, records. Горизонтальный `barchart` байтов и числа таблиц. `table` с gauge-ячейками: tables, bytes, records, активные data files, средний размер файла (`sum(iceberg_table_files_size_bytes) / sum(iceberg_table_data_files)`), сумма `iceberg_table_snapshots`, доля мелких файлов, пустые, старше 30 суток, число таблиц с мелкими файлами, skew, ошибки scrape. Доля мелких — сумма `iceberg_table_small_files_ratio * iceberg_table_data_files` / сумма data files по таблицам, у которых серия ratio есть. Строка открывает свежесть, компакцию и настройки с тем же `exported_namespace`.

### Свежесть

[iceberg-freshness.json](../deploy/grafana/dashboards/iceberg-freshness.json), uid `iceberg-freshness`, заголовок «Iceberg: свежесть».

`stat` таблиц без snapshot и старше 1, 7 и 30 суток. Старше N суток считается только при `iceberg_table_has_snapshot == 1`. `histogram` распределения `iceberg_table_snapshot_age_seconds` по таблицам со snapshot, шаг корзины сутки. Это не `histogram_quantile`. Stacked `barchart` корзин по namespace: нет snapshot, младше суток, 1–7, 7–30, старше 30. Stacked `timeseries` тех же счётчиков. `table` top 50 самых старых, не все таблицы старше 30 суток.

### Компакция

[iceberg-compaction.json](../deploy/grafana/dashboards/iceberg-compaction.json), uid `iceberg-compaction`, заголовок «Iceberg: компакция».

Пороги те же, что у алертов: `iceberg_table_small_files_ratio > 0.5` и `iceberg_table_data_files > 100`, `iceberg_table_partition_skew_ratio > 10` и `iceberg_table_partitions >= 10`. `stat` и горизонтальный `barchart` по namespace. Две `table` с gauge-ячейками: мелкие файлы (ratio, data files, байты, средний размер, возраст кэша) и skew (ratio, partitions, max bytes, возраст кэша). Рядом таблица «средний файл ниже 100 МиБ»: `iceberg_table_files_size_bytes / clamp_min(iceberg_table_data_files, 1) < 104857600` и `iceberg_table_data_files > 2`. И таблица перекоса с отсечкой: `iceberg_table_partition_skew_ratio >= 30` и `iceberg_table_partition_bytes_max >= 31457280`, колонка размера таблицы — `iceberg_table_files_size_bytes`. Дата compaction в эти таблицы не входит. `gauge` «кэш старше 2 ч» считает таблицы с `iceberg_table_manifest_cache_age_seconds > 7200`, чтобы очередь не читали при протухшем скане.

### Рост

[iceberg-capacity.json](../deploy/grafana/dashboards/iceberg-capacity.json), uid `iceberg-capacity`, заголовок «Iceberg: рост».

Stacked `timeseries` суммы байтов top 10 namespace, отдельные линии records и data files, `stat` с `delta(...[7d])`. `barchart` дельты байтов по namespace и top 20 таблиц. `timeseries` `iceberg_tables`. Сравнение на 14 суток появится, когда ряд проживёт две недели. Сейчас якорь — 7 суток.

### Профиль записи

[iceberg-write-profile.json](../deploy/grafana/dashboards/iceberg-write-profile.json), uid `iceberg-write-profile`, заголовок «Iceberg: профиль записи».

`piechart` format, compression, delete, update и merge mode по `iceberg_table_write_config`. `barchart` `iceberg_table_partition_fields`: 0, 1 и 2+. `stat` таблиц с `delete_mode="merge-on-read"`. `table` комбинаций, где delete, update и merge заданы и не совпадают. `stat` `count()` серий `iceberg_table_write_target_file_size_bytes`, `iceberg_table_parquet_page_size_bytes`, `iceberg_table_parquet_row_group_size_bytes` и `iceberg_table_manifest_target_size_bytes`. Пока ключа нет в metadata, серии нет и панель пустая.

## Чего этими правилами не поймать

Откатившийся коммит не меняет snapshot, и экспортер его не видит. Планирование запросов, число попыток коммита и пропущенные файлы при скане приходят из ScanReport и CommitReport движка. Файлы-сироты после rewrite не видны, пока нет отдельной сверки warehouse со snapshot. Успех compaction виден косвенно: падает small-file ratio и delete pressure, растёт средний размер файла.
