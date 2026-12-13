#!/bin/sh
# Optional helper for a fresh clone. Prefer: pip install -r requirements.txt
set -e

pip install -r requirements.txt

if [ ! -f keys.json ]; then
  cp keys_template.json keys.json
  echo "Created keys.json from template — edit it before running updates."
fi

echo "Core deps installed. RYM scraping is optional:"
echo "  pip install git+https://github.com/dbeley/rymscraper.git"
echo "See docs/QUICKSTART.md and docs/PARITY.md"
