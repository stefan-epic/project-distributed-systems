#!/bin/bash
# Builds the final submission from the committed files into dist/:
#   project_final_report_<id>.pdf, project_final_presentation_<id>.pdf and
#   project_final_source_<id>.zip with README.md, code/, report/ and presentation/.
# Run from the repository after compiling report/main.pdf and presentation/slides.pdf.
set -euo pipefail
ID=csbb8932
cd "$(git rev-parse --show-toplevel)"
rm -rf dist && mkdir -p dist/src/code dist/src/report dist/src/presentation
git archive HEAD -- . ':!report' ':!presentation' | tar -x -C dist/src/code
git archive HEAD:report | tar -x -C dist/src/report
git archive HEAD:presentation | tar -x -C dist/src/presentation
cat > dist/src/README.md <<'EOF'
# Never Lose a Move

- `code/`: the implementation; `code/README.md` explains how to build, run and test it, locally with Docker Compose and on AWS.
- `report/`: LaTeX source of the report (`main.tex`, `references.bib`, `figures/` with the plot scripts).
- `presentation/`: LaTeX Beamer source of the slides (`slides.tex`, uses the figures in `report/figures`) and `demo.md`, the steps of the live demo.
EOF
cp report/main.pdf "dist/project_final_report_$ID.pdf"
cp presentation/slides.pdf "dist/project_final_presentation_$ID.pdf"
(cd dist/src && zip -qr "../project_final_source_$ID.zip" .)
rm -rf dist/src
ls -l dist
