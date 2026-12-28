"""Transformer la réponse /api enregistrée en page autonome."""
import json
from pathlib import Path
root = Path(__file__).resolve().parents[1]
html = (root/"app/index.html").read_text()
data = json.loads((root/"docs/resultats.json").read_text())
(root/"SoukLive.html").write_text(html.replace("const snapshot = null;",
    "const snapshot = " + json.dumps(data).replace("<", r"\u003c") + ";"))
