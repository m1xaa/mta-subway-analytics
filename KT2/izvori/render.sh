#!/usr/bin/env bash
# Renderuje dijagram (PNG + vektorski PDF) i dokument Sesije_Projektovanja.pdf
set -euo pipefail
cd "$(dirname "$0")"

URL="file://$(pwd)/dijagram_arhitekture.html"

google-chrome --headless=new --disable-gpu --hide-scrollbars \
  --force-device-scale-factor=2 --window-size=2960,1610 \
  --screenshot="$(pwd)/../Dijagram_Arhitekture.png" "$URL"

google-chrome --headless=new --disable-gpu --no-pdf-header-footer \
  --print-to-pdf="$(pwd)/Dijagram_Arhitekture_vektor.pdf" "$URL"

quarto render Sesije_Projektovanja.qmd
cp Sesije_Projektovanja.pdf ../Sesije_Projektovanja.pdf
