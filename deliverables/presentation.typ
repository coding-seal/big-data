// Template: https://typst.app/universe/package/polylux/
// Compile with: typst compile presentation.typ build/presentation.pdf
#import "@preview/polylux:0.4.0": *

#set page(paper: "presentation-16-9", margin: (x: 0.55in, y: 0.42in), fill: rgb("f8fafc"))
#set text(lang: "ru", size: 17pt, fill: rgb("172033"))
#set par(leading: 0.7em)

#let navy = rgb("172033")
#let blue = rgb("1769aa")
#let teal = rgb("0f766e")
#let muted = rgb("526073")
#let panel(body) = block(width: 100%, inset: 15pt, radius: 8pt, fill: rgb("eef3f8"))[#body]
#let column-panel(height, body) = block(width: 100%, height: height, inset: 15pt, radius: 8pt, fill: rgb("eef3f8"))[#body]
#let example-panel(body) = block(width: 100%, height: 260pt, inset: 15pt, radius: 8pt, fill: rgb("eef3f8"))[#body]
#let chip(label, color: blue) = box(inset: (x: 9pt, y: 4pt), radius: 20pt, fill: color.lighten(82%), text(size: 13pt, fill: color, weight: "bold")[#label])
#let footer = place(bottom + right, dx: -2pt, dy: -2pt)[#text(size: 11pt, fill: muted)[Стр. #context counter(page).display()]]

#slide[
  #align(center + horizon)[
    #v(0.65in)
    #text(size: 40pt, weight: "bold", fill: navy)[Анализ посещаемости #linebreak() статей Википедии]
    #v(0.28in)
    #text(size: 20pt, fill: blue)[Курсовой проект по дисциплине] #linebreak()
    #text(size: 18pt, fill: blue)[«Наука о данных и аналитика больших объемов информации»]
    #v(0.8in)
    #text(size: 17pt)[Ганиуллин Родион Ринатович · Чемодуров Артем Александрович] #linebreak()
    #text(size: 17pt)[Шелковников Дмитрий Сергеевич · Литвин София Романовна] #linebreak()
    #text(size: 17pt)[Группа 5140904/60101 · Преподаватель: Никифоров Игорь Валерьевич] #linebreak()
    #text(size: 16pt, fill: muted)[Санкт-Петербургский политехнический университет Петра Великого] #linebreak()
    #text(size: 16pt, fill: muted)[Санкт-Петербург, 2026]
  ]
]

#slide[
  = Что анализируем
  #grid(columns: (1fr, 1fr), gutter: 18pt,
    column-panel(135pt)[#chip("Раздел Википедии", color: teal) #v(10pt) В результатах показана *English Wikipedia*. Конвейер также поддерживает Simple English Wikipedia.],
    column-panel(135pt)[#chip("Тип трафика", color: teal) #v(10pt) Только настольная версия сайта. Мобильные просмотры в эти результаты не входят.],
  )
  #v(18pt)
  #panel[#chip("Период и единица анализа") #v(10pt) Апрель-октябрь 2026 года, время UTC. Измеряем просмотры одной страницы за час.]
  #footer
]

#slide[
  = Вопросы исследования
  #panel[*Цель:* построить воспроизводимый конвейер, который загружает открытые данные Wikimedia и отвечает на вопросы о посещаемости статей.]
  #v(16pt)
  #grid(columns: (1fr, 1fr, 1fr), gutter: 14pt,
    column-panel(112pt)[#chip("Q1") #v(8pt) #text(size: 14pt)[Суточный профиль просмотров по категориям.]],
    column-panel(112pt)[#chip("Q2") #v(8pt) #text(size: 14pt)[Всплески трафика и правки «In the news».]],
    column-panel(112pt)[#chip("Q3") #v(8pt) #text(size: 14pt)[Затухание интереса после относительного пика.]],
    column-panel(112pt)[#chip("Q4") #v(8pt) #text(size: 14pt)[Связь длины статьи и числа правок с трафиком.]],
    column-panel(112pt)[#chip("Q5") #v(8pt) #text(size: 14pt)[Различия трафика в будни и выходные.]],
    column-panel(112pt)[#chip("Результат") #v(8pt) #text(size: 14pt)[Графики, JSON-результаты и контейнерный образ.]],
  )
  #footer
]

#slide[
  = Аналоги и отличие проекта
  #grid(columns: (1fr, 1fr, 1fr), gutter: 14pt,
    column-panel(280pt)[*Pageviews Analysis* #v(8pt) Сервис Wikimedia для сравнения просмотров отдельных страниц. #v(10pt) *Отличие:* не объединяет просмотры с дампами статей и правок.],
    column-panel(280pt)[*Wikimedia Analytics API* #v(8pt) API выдает готовые счетчики просмотров по страницам и периодам.],
    column-panel(280pt)[*Yoshida et al., 2015* #v(8pt) Исследование связи просмотров Wikipedia и поисковых трендов. #v(10pt) *Отличие:* наш проект исследует пять вопросов на объединенных открытых дампах.],
  )
  #v(18pt)
  #text(size: 12pt, fill: muted)[Pageviews Analysis: pageviews.wmcloud.org · Analytics API: doc.wikimedia.org/analytics-api · Yoshida et al.: doi.org/10.1145/2786451.2786495]
  #footer
]

#slide[
  = Источники данных
  #grid(columns: (1fr, 1fr, 1fr), gutter: 14pt,
    column-panel(135pt)[#chip("Pageviews") #v(9pt) Почасовые просмотры страниц. Это основа всех вопросов о трафике.],
    column-panel(135pt)[#chip("SQL-дампы") #v(9pt) Статьи, их размер, переадресации и категории.],
    column-panel(135pt)[#chip("MediaWiki History") #v(9pt) История правок: число изменений статьи и события «In the news».],
  )
  #v(20pt)
  #panel[Все три набора открыто публикует Wikimedia Foundation. English Wikipedia, один месяц: Bronze 66 ГБ, Silver 3,8 ГБ.]
  #footer
]

#slide[
  = Pageviews: формат и данные
  #grid(columns: (1.2fr, 1fr), gutter: 18pt,
    column-panel(195pt)[#text(size: 21pt)[`en Main_Page 191214 0`] #v(14pt) #text(size: 14pt, fill: muted)[домен · заголовок · просмотры · размер ответа] #v(20pt) Файл: `pageviews-YYYYMMDD-HH0000.gz` #v(8pt) Один файл -- один час UTC.],
    column-panel(195pt)[*Что получаем* #v(12pt) Число просмотров каждой страницы за час. #v(16pt) *Что используем* #v(8pt) Домен, заголовок страницы и число просмотров.],
  )
  #v(20pt)
  #panel[Источник отвечает на вопрос: *какие страницы и когда читали*.]
  #footer
]

#slide[
  = SQL-дампы: статьи и связи
  #grid(columns: (1fr, 1fr, 1fr), gutter: 14pt,
    example-panel[*Статья: `page.sql.gz`* #v(10pt) #text(size: 8.5pt)[#raw(block: true, lang: "sql", "(950,0,'0',0,0,0.535833978344,\n '20260911192410','20260911192410',\n 10993282,19498,'wikitext',NULL)")] #v(10pt) Заголовок, размер, пространство имен, признак переадресации.],
    example-panel[*Переадресация: `redirect.sql.gz`* #v(10pt) #text(size: 8.5pt)[#raw(block: true, lang: "sql", "(24,0,'Catharism','','')\n(46,0,'AS','','')")] #v(10pt) Альтернативное название связывается с основной статьей.],
    example-panel[*Категория: два дампа* #v(10pt) #text(size: 8.5pt)[#raw(block: true, lang: "sql", "-- categorylinks\n(950,'','2025-09-27 09:01:06','',\n 'page',1,241619)\n\n-- linktarget\n(241619,14,'All_pages_needing_cleanup')")] #v(8pt) Категория хранится отдельно и связывается по идентификатору.],
  )
  #v(14pt)
  #panel[Формат одинаков для всех разделов Wikipedia; на слайде приведены реальные строки из Simple English Wikipedia.]
  #footer
]

#slide[
  = MediaWiki History: история правок
  #grid(columns: (1.2fr, 1fr), gutter: 18pt,
    column-panel(235pt)[*Фрагмент `tsv.bz2`* #v(10pt) #text(size: 12pt)[#raw(block: true, lang: "text", "wiki_db       enwiki\nevent_entity  revision\nevent_type    create\nevent_time    2001-01-15 19:27:13.0\npage_title    HomePage\nrevision_cnt  1\ntext_bytes    26")]],
    column-panel(235pt)[*Что получаем* #v(12pt) #list(tight: true,
      [Время и тип каждой правки.],
      [Статью и накопленное число ее правок.],
      [Размер текста и его изменение.],
      [Правки блока «In the news».],
    )],
  )
  #v(20pt)
  #panel[Этот источник добавляет к просмотрам историю развития статьи и контекст новостных правок.]
  #footer
]

#slide[
  = Архитектура: общий вид
  #place(center + horizon)[#image("figures/architecture.svg", width: 90%)]
  #place(bottom + left, dy: -0.28in)[#panel[*Расширение:* новый источник добавляет один модуль загрузки и создает новую таблицу Silver; новый вопрос добавляет один модуль, который читает таблицы Silver и формирует результат Gold. Работающие источники и вопросы менять не нужно.]]
  #footer
]

#slide[
  = Silver: подготовленные таблицы
  #place(center + horizon)[#image("figures/silver-model.svg", width: 86%)]
  #place(bottom + left, dy: -0.28in)[#panel[Silver связывает просмотры с данными о статьях, переадресациях, категориях и правках. Эти таблицы являются общим входом для всех вопросов анализа.]]
  #footer
]

#slide[
  = Gold: результаты для графиков
  #place(center + horizon)[
    #grid(columns: (1fr, auto, 1fr, auto, 1fr), gutter: 8pt,
      column-panel(165pt)[*Вопрос Q1-Q5* #v(7pt) Читает только нужные таблицы Silver.],
      align(center + horizon)[#text(size: 24pt, fill: blue)[->]],
      column-panel(165pt)[*Агрегированный результат* #v(7pt) Небольшой набор строк с рассчитанными показателями.],
      align(center + horizon)[#text(size: 24pt, fill: blue)[->]],
      column-panel(165pt)[*Gold JSON и график* #v(7pt) Vega-Lite описывает данные, оси и тип визуализации.],
    )
  ]
  #footer
]

#slide[
  = Apache Spark и масштабирование
  #grid(columns: (1fr, 1fr), gutter: 18pt,
    column-panel(145pt)[*Текущий запуск* #v(9pt) PySpark 3.5.1, Python 3.11, `local[*]`. Все ядра локальной машины выполняют задачи Spark параллельно.],
    column-panel(145pt)[*Рост нагрузки* #v(9pt) Тот же DataFrame-код выполняется на Spark-кластере: меняются master и общее хранилище, а не модель данных.],
  )
  #v(18pt)
  #panel[*Ограничение:* в `local[*]` исполнители находятся в JVM драйвера. Для enwiki задано `SPARK_DRIVER_MEMORY=6g`; настройки heap после запуска JVM уже не влияют на лимит.]
  #v(20pt)
  #text(size: 15pt, fill: muted)[English Wikipedia, один месяц: `build-silver` около 2 ч, `build-gold` около 1 ч. Партиции `date` и `hour` сокращают чтение при ограничении временного окна.]
  #footer
]

#slide[
  = Результаты: категории по часам
  #place(center + horizon)[#image("figures/q1_topic_time_monthly.svg", height: 3.5in)]
  #place(bottom + left, dy: -0.28in)[#text(size: 14pt, fill: muted)[Категории пересекаются, поэтому линии нельзя суммировать.]]
  #footer
]

#slide[
  = Метод Q2: относительный всплеск
  #v(1.05in)
  #align(center)[#text(size: 28pt, fill: blue)[$ "spike"(p, t) = frac("views"(p, t), "avg"_t "views"(p, t)) $]]
  #v(12pt)
  #align(center)[#text(size: 14pt, fill: muted)[`p` -- статья, `t` -- час; знаменатель -- среднее число просмотров этой статьи за период.]]
  #v(0.8in)
  #panel[*Почему не абсолютный максимум?* #v(9pt) Главная страница имеет большой, но ровный трафик. Она не должна вытеснять статью с редким кратным ростом.]
  #footer
]

#slide[
  = Результаты: всплески просмотров
  #place(center + horizon)[#image("figures/q2_spikes_monthly.svg", height: 3.5in)]
  #place(bottom + left, dy: -0.28in)[#text(size: 14pt, fill: muted)[Источник новостей ITN не дал надежного объяснения всплесков.]]
  #footer
]

#slide[
  = Результаты: затухание после относительного пика
  #place(center + horizon)[#image("figures/q3_decay_monthly.svg", height: 3.3in)]
  #footer
]

#slide[
  = Результаты: длина статьи и просмотры
  #place(center + horizon)[#image("figures/q4_length_monthly.svg", height: 3.7in)]
  #footer
]

#slide[
  = Результаты: трафик по дням недели
  #place(center + horizon)[#image("figures/q5_weekday_monthly.svg", height: 3.5in)]
  #footer
]

#slide[
  = Инфраструктура и демонстрация образа
  #grid(columns: (1fr, 1fr, 1fr), gutter: 12pt,
    column-panel(115pt)[*Код* #v(7pt) Python 3.11 · PySpark 3.5.1 · JDK 17 · `uv`],
    column-panel(115pt)[*Данные* #v(7pt) Локальный том · Parquet · 66 ГБ Bronze / 3,8 ГБ Silver за месяц],
    column-panel(115pt)[*Поставка* #v(7pt) Docker или Podman · GitHub Container Registry],
  )
  #v(20pt)
  ```bash
  docker run --rm -e BIG_DATA_CONFIG=config.enwiki.yaml \
    -e SPARK_DRIVER_MEMORY=6g -v "$(pwd)/data:/app/data" \
    ghcr.io/coding-seal/big-data:latest
  ```
  #v(12pt)
  #panel[*Демонстрация:* образ, команда запуска, сохранённые Bronze/Silver/Gold-артефакты и JSON-графики.]
  #footer
]

#slide[
  = Выводы, источники, репозиторий
  #list(
    [Реализован расширяемый Spark-конвейер для трёх открытых источников Wikimedia.],
    [Пять модулей вопросов формируют агрегированные результаты и Vega-Lite графики.],
    [Контейнерный образ, конфигурации и lockfile позволяют воспроизвести запуск.],
  )
  #v(16pt)
  #text(size: 15pt)[1. Wikimedia Pageview complete dumps · 2. Wikimedia database dumps · 3. MediaWiki History dumps · 4. Apache Spark 3.5.1 documentation · 5. Vega-Lite documentation #linebreak() 6. Yoshida et al. (2015), *Wikipedia Page View Reflects Web Search Trend*, doi.org/10.1145/2786451.2786495]
  #v(16pt)
  #panel[*Репозиторий:* https://github.com/coding-seal/big-data]
  #footer
]
