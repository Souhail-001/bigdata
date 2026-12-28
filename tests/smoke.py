"""À lancer sur l'hôte après docker compose up. Aucune dépendance Python."""
import json
from pathlib import Path
import subprocess
import time
from urllib.request import urlopen
from audit import audit

PROJECT = Path(__file__).resolve().parents[1]
URL = "http://127.0.0.1:8080/api"


def wait_for(condition, seconds=300):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            data = json.load(urlopen(URL, timeout=6))
            if "batch" in data and "live" in data and condition(data["live"]):
                return data
        except OSError:
            pass
        time.sleep(4)
    raise TimeoutError("Consulter docker compose logs --tail 60 batch stream producer dashboard")


def inject(*args):
    subprocess.run(["docker", "compose", "exec", "-T", "producer", "python", *args],
                   cwd=PROJECT, check=True)


initial = wait_for(lambda s: s["quality"]["raw"] > 0, 1200)
audit(initial)
q = initial["live"]["quality"]
inject("tests/replay.py")
wait_for(lambda s: s["quality"]["duplicates"] > q["duplicates"] and
         s["quality"]["rejected"] > q["rejected"])
print("OK : doublon et rejet")
prior = wait_for(lambda s: True)["live"]
def sfax_count(view):
    return sum(r["refused"] for r in view["rows"] if r["city"] == "Sfax")
inject("app/source.py", "incident")
final = wait_for(lambda s: sfax_count(s) >= sfax_count(prior) + 240 and
                 any(r["alert"] and r["city"] == "Sfax" for r in s["rows"]))
print("OK : l’alerte de Sfax est visible dans l’API", final["live"]["quality"])
