#!/usr/bin/env bash
# Signs a "kafka-client" keystore off the main project's existing CA, and copies
# the shared truststore in alongside it — so this directory is self-contained
# and doesn't need to reach outside scala-clients/ at runtime.
# Requires: openssl. Must be run after ../scripts/generate-certs.sh has already
# created ../ssl/ca.crt, ../ssl/ca.key, and ../ssl/kafka.truststore.p12.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_SSL_DIR="$(cd "${SCRIPT_DIR}/../ssl" && pwd)"
SSL_DIR="${SCRIPT_DIR}/ssl"
VALIDITY=3650
CERT_PASS="${KAFKA_SSL_KEYSTORE_PASSWORD:-kafka123}"
NODE="kafka-client"

if [[ ! -f "${PROJECT_SSL_DIR}/ca.crt" || ! -f "${PROJECT_SSL_DIR}/ca.key" ]]; then
    echo "ERROR: ${PROJECT_SSL_DIR}/ca.{crt,key} not found."
    echo "Run ../scripts/generate-certs.sh first to create the project CA."
    exit 1
fi

if [[ ! -f "${PROJECT_SSL_DIR}/kafka.truststore.p12" ]]; then
    echo "ERROR: ${PROJECT_SSL_DIR}/kafka.truststore.p12 not found."
    echo "Run ../scripts/generate-certs.sh first to create the truststore."
    exit 1
fi

mkdir -p "${SSL_DIR}"

cp "${PROJECT_SSL_DIR}/kafka.truststore.p12" "${SSL_DIR}/kafka.truststore.p12"
echo "Copied truststore: ${SSL_DIR}/kafka.truststore.p12"

KEYSTORE="${SSL_DIR}/${NODE}.keystore.p12"
if [[ -f "${KEYSTORE}" ]]; then
    echo "Client keystore already exists: ${KEYSTORE} (delete it to regenerate)"
    exit 0
fi

echo "Generating client keystore..."

SAN_CFG=$(mktemp)
cat > "${SAN_CFG}" <<SANCFG
[req]
distinguished_name = req_dn
req_extensions     = v3_req
prompt             = no

[req_dn]
CN = ${NODE}
OU = Kafka
O  = Kafka
C  = US

[v3_req]
subjectAltName = DNS:${NODE},DNS:localhost,IP:127.0.0.1
SANCFG

openssl req -newkey rsa:2048 -nodes \
    -keyout "${SSL_DIR}/${NODE}.key" \
    -out    "${SSL_DIR}/${NODE}.csr" \
    -config "${SAN_CFG}"

openssl x509 -req -days ${VALIDITY} \
    -in       "${SSL_DIR}/${NODE}.csr" \
    -CA       "${PROJECT_SSL_DIR}/ca.crt" \
    -CAkey    "${PROJECT_SSL_DIR}/ca.key" \
    -CAcreateserial \
    -out      "${SSL_DIR}/${NODE}.crt" \
    -extensions v3_req \
    -extfile  "${SAN_CFG}"

openssl pkcs12 -export \
    -in       "${SSL_DIR}/${NODE}.crt" \
    -inkey    "${SSL_DIR}/${NODE}.key" \
    -certfile "${PROJECT_SSL_DIR}/ca.crt" \
    -name     "${NODE}" \
    -out      "${KEYSTORE}" \
    -passout  "pass:${CERT_PASS}"

rm -f "${SAN_CFG}" "${SSL_DIR}/${NODE}.key" "${SSL_DIR}/${NODE}.csr" "${SSL_DIR}/${NODE}.crt"

echo "Done."
echo "  ${SSL_DIR}/kafka.truststore.p12"
echo "  ${KEYSTORE}"
