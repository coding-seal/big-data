{ pkgs ? import <nixpkgs> {} }:

pkgs.mkShell {
  packages = [
    pkgs.typst
    pkgs.typstyle
    pkgs.liberation_ttf
    pkgs.plantuml
    pkgs.graphviz
  ];

  TYPST_FONT_PATHS = "${pkgs.liberation_ttf}/share/fonts/truetype";

  shellHook = ''
    echo "Typst environment: typst $(typst --version)"
    echo "Diagrams: plantuml -tsvg -o ../figures diagrams/*.puml"
    echo "Build: typst compile report.typ build/report.pdf"
  '';
}
