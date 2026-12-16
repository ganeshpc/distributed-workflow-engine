#!/usr/bin/env bash
# Writes a local self-signed certificate for the Compose edge proxy.
# The private key is gitignored. It is a laptop demo key, mode 644 so the
# Caddy image user can read the bind mount. Do not use it anywhere else.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
out="${root}/docker/certs"
mkdir -p "${out}"

if [[ -f "${out}/localhost.crt" && -f "${out}/localhost.key" ]]; then
  echo "Already present: ${out}/localhost.crt"
  exit 0
fi

cfg="$(mktemp)"
trap 'rm -f "${cfg}"' EXIT
cat > "${cfg}" <<'EOF'
[req]
distinguished_name = dn
x509_extensions = v3_req
prompt = no
[dn]
CN = localhost
[v3_req]
subjectAltName = DNS:localhost,IP:127.0.0.1
keyUsage = digitalSignature, keyEncipherment
extendedKeyUsage = serverAuth
basicConstraints = CA:FALSE
EOF

openssl req -x509 -newkey rsa:2048 -sha256 -days 825 -nodes \
  -keyout "${out}/localhost.key" \
  -out "${out}/localhost.crt" \
  -config "${cfg}"
chmod 644 "${out}/localhost.crt" "${out}/localhost.key"
echo "Wrote ${out}/localhost.crt and ${out}/localhost.key"
echo "Local dev material only. Do not reuse this key off this laptop."
