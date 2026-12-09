// Formatting derived from reference/examples/Отчет_Современные_проблемы_ПИ_1С.docx
// (word/styles.xml: Normal/heading1/heading2, word/document.xml: sectPr page setup).

#let university = "Санкт-Петербургский политехнический университет Петра Великого"
#let institute = "Институт компьютерных наук и технологий"
#let school = "Высшая школа программной инженерии"

#let discipline = "Наука о данных и аналитика больших объемов информации"
#let city = "Санкт-Петербург"
#let year = "2026"

// pgMar twips -> cm: top/bottom 992 (1.75cm), left 1417 (2.5cm), right 907 (1.6cm)
// Table captions above (ГОСТ convention), figure/diagram captions below, both
// numbered as a single running sequence per kind ("Таблица N" / "Рисунок N").
#let captioned-table(caption, body) = figure(
  caption: caption,
  kind: table,
  supplement: [Таблица],
)[#body]

#let diagram(caption, body) = figure(
  caption: caption,
  kind: image,
  supplement: [Рисунок],
)[#body]

#let page-setup(body) = {
  show figure.where(kind: table): set figure.caption(position: top)
  set page(
    paper: "a4",
    margin: (top: 1.75cm, bottom: 1.75cm, left: 2.5cm, right: 1.6cm),
    numbering: "1",
    number-align: center,
  )
  // Liberation Serif: metric-compatible free substitute for Times New Roman.
  set text(font: "Liberation Serif", size: 13pt, lang: "ru")
  set par(
    justify: true,
    leading: 1.25em / 1.3, // docx line=300 (auto, /240) ~= 1.25x single
    first-line-indent: 1.05cm,
    spacing: 0.7em, // docx spacing after=140 (7pt) at 13pt body text
  )
  set heading(numbering: none)
  show heading.where(level: 1): it => {
    set align(center)
    set text(size: 16pt, weight: "bold")
    set par(first-line-indent: 0pt)
    v(14pt, weak: true)
    it.body
    v(10pt, weak: true)
  }
  show heading.where(level: 2): it => {
    set align(left)
    set text(size: 13.5pt, weight: "bold")
    set par(first-line-indent: 0pt)
    v(9pt, weak: true)
    it.body
    v(6pt, weak: true)
  }
  show heading.where(level: 3): it => {
    set align(left)
    set text(size: 13pt, weight: "bold")
    set par(first-line-indent: 0pt)
    v(9pt, weak: true)
    it.body
    v(4pt, weak: true)
  }
  body
}

#let title-page(student, group, supervisor, topic) = {
  set page(numbering: none)
  set text(font: "Liberation Serif", lang: "ru")
  set align(center)
  set par(first-line-indent: 0pt, spacing: 0pt)
  text(14pt)[
    #university \
    #institute \
    #school
  ]
  v(1fr)
  text(16pt, weight: "bold")[ОТЧЁТ ПО ИТОГОВОЙ РАБОТЕ]
  v(15pt)
  text(14pt)[по дисциплине «#discipline»]
  v(20pt)
  text(14pt)[на тему:]
  v(9pt)
  text(14pt, weight: "bold")[«#topic»]
  v(1fr)
  align(left)[
    Выполнил
    #v(2pt)
    #grid(
      columns: (1fr, auto),
      align: (left, right),
       [Команда гр. #group], [#student],
    )
    #v(12pt)
    #grid(
      columns: (1fr, auto),
      align: (left, right),
      [Руководитель], [#supervisor],
    )
  ]
  v(1fr)
  text(14pt)[
    #city \
    #year
  ]
  pagebreak()
}
