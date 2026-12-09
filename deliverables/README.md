# Отчёт и презентация

Исходники итоговых материалов по проекту находятся в этом каталоге и
собираются только средствами Nix shell. `report.typ` содержит отчёт,
`presentation.typ` — слайды 16:9.

```sh
nix-shell
plantuml -tsvg -o ../figures diagrams/*.puml
typst compile report.typ build/report.pdf
typst compile presentation.typ build/presentation.pdf
```

Для непрерывной сборки добавьте `--watch` после `compile`. Перед сдачей
заполните поля автора и группы в обоих исходниках, добавьте реальные
экспортированные графики и скриншоты в `figures/`, затем замените
соответствующие пометки `TODO`.

`diagrams/` содержит исходники PlantUML, а `figures/*.svg` — их производные
файлы для Typst. `build/` содержит производные PDF-файлы и не должен попадать
в репозиторий.
