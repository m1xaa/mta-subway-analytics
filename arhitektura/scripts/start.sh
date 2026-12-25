#!/usr/bin/env bash
# Podiže kompletnu arhitekturu. Opcioni argumenti: imena servisa (podrazumevano svi).
set -euo pipefail
cd "$(dirname "$0")/.."

# Pri prvom pokretanju pravi .env i umesto GENERISI upisuje nasumične lozinke i ključeve.
if [ ! -f .env ]; then
  python3 - <<'PY'
import base64, os, re, secrets

def value(match):
    if match[1] == "AIRFLOW_FERNET_KEY":          # Fernet ključ: 32 bajta, base64
        return f"{match[1]}={base64.urlsafe_b64encode(os.urandom(32)).decode()}"
    return f"{match[1]}=Mta1{secrets.token_hex(12)}"

text = re.sub(r"^([A-Z_]+)=GENERISI$", value, open(".env.example").read(), flags=re.M)
with open(os.open(".env", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as env:
    env.write(text)
PY
  echo "> Napravljen je .env sa novim lozinkama."
fi
docker network inspect asvsp >/dev/null 2>&1 || docker network create asvsp >/dev/null

echo "> Podižem servise..."
docker compose up -d "$@"

echo "> Čekam da servisi postanu spremni..."
./scripts/status.sh --wait
