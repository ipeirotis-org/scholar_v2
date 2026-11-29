#!/bin/bash
# Build lecture-carbon.pdf.
# Usage: paper/manuscript_qss/build_lecture.sh   (run from anywhere; writes the PDF and auxiliary files here)
set -euo pipefail
cd "$(dirname "$0")"
if kpsewhich libertine.sty > /dev/null 2>&1; then
  TEX=pdflatex
else
  export OSFONTDIR="/usr/share/texmf/fonts/opentype:${HOME}/.local/share/fonts"
  TEX=lualatex
fi
run() { "$TEX" -interaction=nonstopmode -halt-on-error lecture-carbon > /dev/null; }
run; bibtex lecture-carbon > /dev/null
for _ in 1 2 3; do run; done
grep -H -E "undefined|Rerun to get" lecture-carbon.log || echo "lecture-carbon.pdf built; references resolved"
