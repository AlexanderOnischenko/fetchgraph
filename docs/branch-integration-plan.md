# План релизов и консолидации веток FetchGraph

## Консолидация 2 декабря 2026 года

В `dev` fast-forward включена полная история общей ветки
`feature/text2sql-improvements` до `11a5c20`. Коммиты сохранены без squash и
переписывания. Отдельный коммит `c24fa00` завершает существующие локальные
настройки crash capture и документацию интеграции.

Зависимость — опубликованный `structured-output-repair==0.4.0` из PyPI,
с сохранением импорта `llm_output_repair`. Старый дистрибутив
`llm-output-repair` удалён из рабочего окружения. Проверены SHA256 wheel,
`pip check`, зависимости в собранных wheel/sdist, 931 тест и 35 smoke-тестов
repair/Retrieval API. Все 200 результатов replay совпали с принятой веткой;
159 из 175 исходных автоматических ожиданий выполнены. Первые планы в этом
сравнении заморожены; свежий парный прогон всех LLM-вызовов не выполнялся.

Удалены 32 временные, дублирующие или уже включённые локальные ветки,
шесть существовавших временных worktree и записи отсутствующих worktree.
До удаления создан и проверен восстановлением архив
`.local/dev-integration-20261202/all-refs-and-stashes.bundle`.
Незакоммиченные патчи временных worktree и их новые файлы сохранены рядом
с архивом. Все восемь stash оставлены без изменений.

Остались `main`, `dev` и девять веток с самостоятельными неслитыми изменениями:
четыре `codex/*`, `feature/dsl`, `feature/no-dsl`, `feature/schema-binding`,
`feature/json-grammar-hints`, `qwen-text2sql`. Они не включались автоматически
в эту интеграцию. Их исторические планы ниже сохраняются для отдельного разбора.

Репозиторные навыки Loop Engineer и Text2SQL Benchmark включены в `.agents/skills`;
временные локальные архивы и worktree исключены через `/.local/` в `.gitignore`.

## Исторический план на 21 ноября 2026 года

Срез на 21 ноября 2026 года. Единственное направление публикации кода — **feature/fix → dev → main**. У каждого релиза свой зафиксированный SHA кандидата. Вливание feature в dev и выпуск версии — два отдельных решения. Предлагается сначала выпустить уже накопленный tracer/replay, затем самостоятельный Retrieval API с MCP, затем закончить общий compiler/binding на основе Qwen.

## Первый релиз выполнен

21 ноября 2026 года выпущен v0.2.2. Подготовка вошла в dev через PR 155, затем dev вошёл в main через PR 156. Тег и опубликованный релиз указывают на main 9c848098da770059fb9e509f2264168578b96ddd. Dev синхронизирован fast-forward с этим же коммитом. Временная release/0.2.2 удалена после интеграции.

Полный локальный прогон — 454 passed и 1 skip из-за пустого backlog. CI Python 3.11 прошёл на обоих PR. Проверены wheel, sdist, пересборка wheel из sdist и воспроизведение шести replay fixtures установленным пакетом. Workflow 44891954836 успешно опубликовал пакет в TestPyPI и PyPI. Отдельно скачанный из PyPI wheel проверен по SHA256 из метаданных индекса и воспроизвёл те же шесть fixtures.

Новые run directory timestamps используют UTC. Старые timestamps без offset интерпретируются как UTC. Для старых локальных записей README_demo_qa описывает уточнение времени через ISO 8601 metadata с исходным offset.

[Релиз v0.2.2](https://github.com/AlexanderOnischenko/fetchgraph/releases/tag/v0.2.2) · [PR 156](https://github.com/AlexanderOnischenko/fetchgraph/pull/156) · [PyPI 0.2.2](https://pypi.org/project/fetchgraph/0.2.2/)

## Второй релиз выполнен

21 ноября 2026 года выпущен v0.3.0. MCP-ветка обновлена от dev 0.2.2,
включена в dev через PR 157, затем dev включён в main через PR 158.
Dev, main и v0.3.0 указывают на 9420351c39711389bd522b7ff7d3658849221cb0.
Интегрированная feature/fetchgraph-mcp удалена локально и на origin.

Приёмка реального inference выполнена прямым Python-подключением FetchGraph
к qwen3.8 на MacBook-Air-Maria.local. retrieve вернул n=1000 с исполненным
планом и provenance. answer из установленного wheel вернул answered,
1000 [1] и проверяемый bundle. Планирование заняло 337 секунд, синтез
108 секунд. В локальном fetchgraph.local.toml настроен timeout_s=600,
адрес inference исключается из HTTP proxy через NO_PROXY.

Полный локальный прогон — 595 passed, 1 skip из-за пустого backlog.
Python 3.11 CI прошёл на обоих PR, проверены Ruff, Pyright, SDK stdio,
wheel и sdist, пересборка и установка wheel из sdist.
Публикация в TestPyPI/PyPI завершилась успешно, workflow 44897640426.
Скачанный из PyPI wheel проверен по SHA256 и публичным моделям/API.

[Релиз v0.3.0](https://github.com/AlexanderOnischenko/fetchgraph/releases/tag/v0.3.0)
· [PyPI 0.3.0](https://pypi.org/project/fetchgraph/0.3.0/)

## Что проверено

По живому `git ls-remote --heads --tags origin` есть **9 удалённых веток**. В локальном репозитории 15 веток и 8 записей stash. Источником состава origin служил ответ сервера. Локальные remote-tracking refs включают удалённые на сервере имена. Получен актуальный `origin/main`. Аудит выполнялся на копиях деревьев, без публикации или изменения истории веток.

| Дерево | Проверка и результат |
|---|---|
| origin/main `c15824c` и dev `1b49f5c` | По отношению к общей базе есть 5 собственных коммитов main (README и vision.md) и 173 коммита dev. Пробный трёхсторонний merge проходит. Простое замещение дерева main деревом dev потеряло бы документацию. |
| dev `1b49f5c` | На чистой копии, Python 3.12, фильтр CI `not slow and not known_bad`: 446 passed, 1 failed, 5 deselected. Падают ожидания порядка прогонов demo QA. Отдельно тот же тест в TZ=UTC проходит. Собраны sdist и wheel 0.2.2, проверен запуск установленного `fetchgraph-tracer --help`. |
| feature/fetchgraph-mcp `cc624cb` | Локальная ветка на 3 коммита впереди dev, прямое fast-forward возможно на этом срезе. В предыдущей проверке данной версии прошли тесты API, stdio-клиент и сценарный HTTP inference из установленного wheel. Приёмка реальной модели проводится прямым подключением FetchGraph к qwen3.8 на MacBook-Air-Maria.local по уточнению пользователя. |
| qwen-text2sql `4304b52` | Локальная вершина содержит dev, 49 коммитов сверх dev и 30 сверх удалённой вершины `80a9878` (часть разницы — синхронизация истории). На чистом локальном дереве с фильтром CI прошёл 761 тест, 5 исключены. Ветка меняет 93 файла относительно dev. |
| MCP + локальный Qwen | Трёхсторонний merge проходит, списки файлов, изменённых относительно dev, не пересекаются. На пробном общем дереве прошли 900 тестов с фильтром CI, 5 исключены фильтром. Модуль tests/mcp/test_stdio.py в этом прогоне исключён отдельно. Это позволяет планировать части отдельно. RetrievalEngine и узловой compiler Qwen всё ещё нуждаются в явной интеграции. |

## Очерёдность PR

1. **R1 — tracer/replay и нормализация из текущего dev.** В dev уже поступили tracer из PR 113, Qwen normalizer fix из PR 151, улучшения compare, chat и fixture-green. Пользовательский сценарий релиза — нормализовать план, записать события, извлечь и повторить replay fixture, сравнить прогоны demo QA. Зафиксировать этот состав до включения MCP и нового Qwen pipeline.
2. **Один небольшой fix → dev.** В `examples/demo_qa/compare_resolver.py` строка времени из имени каталога превращается в naive datetime, а ISO-метаданные с Z задают UTC. В `qwen-text2sql` коммит `ed5c0ca` содержит четырёхстрочную правку resolver; это источник для переноса отдельного изменения. Batch и runner формируют имена через локальный datetime.now(). Установить единую семантику для новых записей и детерминированное правило для старых без offset. В приёмке создать каталог штатным writer, сравнить с ISO-метаданными, проверить UTC, Europe/Moscow и существующие legacy-каталоги. Одного зелёного CI в UTC недостаточно.
3. **Подготовить dev к первому dev → main.** Синхронизировать пять документальных коммитов main в dev обычным merge, проверить собранный README и vision.md. В примерах R1 использовать API доступного wheel. Запустить CI на поддерживаемом Python 3.11 и тест выбора времени в двух поясах. Из sdist собрать wheel, в чистом окружении проверить import и цепочку tracer export → replay на штатной fixture. После этого открыть PR с head dev, base main. На период его проверки зафиксировать состав dev. Предпочтителен merge с сохранением ancestry, затем синхронизация dev с опубликованным main.
4. **Выпустить R1.** В dev сейчас версия 0.2.2, в main — 0.2.0. Предлагаемая версия 0.2.2, если она свободна в PyPI и TestPyPI. В удалённых тегах последний v0.2.0. Проверить номер перед публикацией. Тег ставить на принятый main SHA, затем создать GitHub Release. Workflow запускается на release.published, шаг с названием «dry-run» фактически загружает файлы в TestPyPI перед PyPI. Проверить обе цели и их credentials. [Опубликованные версии PyPI](https://pypi.org/project/fetchgraph/#history)
5. **R2 — Retrieval API и MCP.** Сохранить и опубликовать локальный tip `cc624cb` как feature-ветку при начале исполнения плана. Подтянуть выпущенный dev, сохранить документацию main при обновлении README. Три коммита дают зависимость artifact context → MCP → самостоятельный retrieve. Проверить wheel с extra retrieval и mcp, прямое подключение FetchGraph к qwen3.8 на MacBook-Air-Maria.local с проверкой через Python API; MCP lifecycle через SDK, сценарий catalog → retrieve → read, и ask с проверяемой ссылкой. Зафиксировать известное ограничение одного логического источника. Когда проверки пройдут — один PR feature → dev, назначить новую версию в dev (предложение 0.3.0 для нового API), затем отдельный dev → main.
6. **R3 — Qwen/compiler.** Работать от локального `4304b52`, сохранить этот SHA до переноса. Восемь stash разобрать отдельно, держать их до решения по содержимому. Особенно важен `stash@{0}` (`8aa681e`): родитель `4304b52`, 35 файлов, включая незакоммиченные изменения валидаторов, compile/bind replay, снимки схем и проектные документы. Не применять весь stash автоматически к MCP. Сначала выбрать воспроизводимые кейсы, затем соответствующие исправления. На актуальном dev объединить planner/validator с RetrievalEngine через одну границу compile/bind. Проверить принятый и отклонённый селектор через retrieve, SQL и pandas, одинаковые правила полей и join, сохранение фактически исполненного селектора в provenance. В Qwen узловой normalizer включается через `use_pipeline_normalizer`, default False; в known_bad есть fixture для aggregation_normalize. Установить статус этого случая и проверить совместимость legacy/default. Если полезная часть готова отдельно — оформить законченный PR с тестом через публичный API. После готовности собрать следующий dev → main. R3 не блокирует R1/R2.

## Судьба остальных веток

| Ветка или группа | Что с ней сделать |
|---|---|
| origin/codex/add-factory-function-in-core.py `8b52079`, открытый PR 8 в dev | В dev уже есть публичный create_generic_agent. У старого PR отличаются custom_llm_plan/custom_llm_synth, max_context_tokens и default task_profile. Сверить востребованность именно этих параметров. Если нужны — маленький совместимый PR с тестом вызова. Иначе закрыть PR 8 как superseded и удалить ветку после фиксации решения. [PR 8](https://github.com/AlexanderOnischenko/fetchgraph/pull/8) |
| origin/codex/review-compliance-with-tracer-v2-specification `e40d348` | PR 119 закрыт без merge. Повторное слияние даёт 8 конфликтных путей. В dev есть `124a32e` и `c3b6935`, связанные с tracer v2 и resource_read. Сверить наблюдаемое поведение старых тестов по выбору run/replay, export, ресурсам и fixture CLI на R1. Перенести только подтверждённые пробелы. Если покрыты — закрыть ветку. [PR 119](https://github.com/AlexanderOnischenko/fetchgraph/pull/119) |
| origin/feature/schema-binding `beaf382`, открытый PR 66 в dev | 17 конфликтных путей, в том числе устаревшая раскладка relational providers. Перенести в линию R3 проверяемые правила binding, qualifier recovery, группировок и учёта limit, которых ещё нет на текущих провайдерах. Проверить старые тесты на новом коде. Когда каждому уникальному контракту назначен результат или явный отказ — закрыть PR 66 со ссылкой на замену. [PR 66](https://github.com/AlexanderOnischenko/fetchgraph/pull/66) |
| origin/codex/fix-type-assignment-errors-in-bind.py `c5d8be6` и локальная codex/implement-deterministic-schema-binding `d34f403` | Это входы в семейство schema-binding (PR 64 и 53). Суммарный patch-id локальной deterministic-ветки совпадает с `18acc92`. Файлы src/fetchgraph/schema и test_schema_binding_v1.py типизационной ветки совпадают с feature/schema-binding, но весь tip отличается в 10 файлах, включая 442 строки тестов streaming joins. Сверить с существующими tests/test_streaming_cross_joins.py в dev, сохранить уникальные assertions. После этого убрать указатели. [PR 64](https://github.com/AlexanderOnischenko/fetchgraph/pull/64) · [PR 53](https://github.com/AlexanderOnischenko/fetchgraph/pull/53) |
| origin/feature/dsl `a1229e2`, origin/feature/no-dsl `34ba671`, локальная codex/add-boundquery-intermediate-layer `9adbdc0` | Две реализации от общей базы `f27f5db`, по 4 конфликтных пути с dev. У no-dsl есть код DSL, отличие включает изолированный sketch adapter и planning hints. У dsl — compiler и компактный каталог. PR 45 вошёл в feature/dsl как `d0f0997`, но локальный tip BoundQuery отличается от этого коммита в 9 путях. В рамках R3 выбрать один формат на границе planner, сопоставить тесты schema validation, auto-join, refetch и catalog. Перенести уникальные сценарии небольшими PR в dev. Пользовательский DSL выпускать только при выбранном публичном контракте. Затем убрать альтернативные ветки. [PR 45](https://github.com/AlexanderOnischenko/fetchgraph/pull/45) |
| Локальные archgraph-adapter, feature/tracer, fix/qwen-normaizer, fix_model_overrides | Archgraph-adapter указывает точно на dev; незакоммиченный ранее artifact context сохранён в MCP `ef08120`. Остальные три tip — предки dev. После фиксации SHA можно убрать локальные указатели. Название stash archgraph-adapter требует отдельного учёта. |
| Локальные codex/format-make-chat-output-with-colors и codex/implement-file-resource-validation-in-replay | В первом случае синтетический merge даёт дерево текущего dev без изменений. Во втором суммарный patch-id совпал с `b6a58fc` (PR 150). Обе удалённые ветки уже отсутствуют. Можно убрать локальные указатели с записью SHA. |
| Устаревшие origin/* и локальная main `5fd4e42` | Сначала сохранить перечень ссылок, выделить нужные объекты для локального архива. Затем выполнить prune remote-tracking refs, локальную main обновить fast-forward до origin/main. Для stale ref решение о prune не означает, что код был интегрирован. |

**Целевое состояние.** Во время R2/R3 достаточно линий main, dev, MCP и Qwen. После приёмки каждой feature удалить её рабочую ветку. Устаревшие эксперименты с нерешённой судьбой сохранить отдельным локальным git bundle с проверкой восстановления, включая локальные вершины и все восемь stash по SHA (старые записи представлены reflog). После публикации и переноса полезных изменений в origin останутся две долгоживущие ветки. Закрытие PR, удаление веток, публикация тегов и пакетов — операции исполнения плана.
