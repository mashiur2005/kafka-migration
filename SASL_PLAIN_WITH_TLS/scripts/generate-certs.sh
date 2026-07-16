#!/usr/bin/env bash
# Generates a CA + per-node PKCS12 keystores + a shared PKCS12 truststore.
# Requires: openssl and keytool (JDK) on the host machine
set -euo pipefail

SSL_DIR="${1:-./ssl}"
VALIDITY=3650
CERT_PASS="${KAFKA_SSL_KEYSTORE_PASSWORD:-kafka123}"
NODES=(broker1 broker2 broker3 broker4 broker5)

mkdir -p "$SSL_DIR"

# ── 1. Certificate Authority ─────────────────────────────────────────────────
if [ ! -f "${SSL_DIR}/ca.key" ]; then
    echo "Generating CA..."
    openssl genrsa -out "${SSL_DIR}/ca.key" 2048

    openssl req -new -x509 -days ${VALIDITY} \
        -key  "${SSL_DIR}/ca.key" \
        -out  "${SSL_DIR}/ca.crt" \
        -subj "/CN=Kafka-CA/OU=Kafka/O=Kafka/C=US"
    echo "  CA certificate: ${SSL_DIR}/ca.crt"
fi

# ── 2. Shared truststore (CA cert only) ──────────────────────────────────────
# Must use keytool — openssl PKCS12 certs lack Java's "trustedCertEntry" marker
if [ ! -f "${SSL_DIR}/kafka.truststore.p12" ]; then
    echo "Creating truststore with keytool..."
    keytool -importcert -alias CARoot \
        -file "${SSL_DIR}/ca.crt" \
        -keystore "${SSL_DIR}/kafka.truststore.p12" \
        -storepass "${CERT_PASS}" \
        -storetype PKCS12 \
        -noprompt
    echo "  Truststore: ${SSL_DIR}/kafka.truststore.p12"
fi

# ── 3. Per-node keystore ──────────────────────────────────────────────────────
for node in "${NODES[@]}"; do
    KEYSTORE="${SSL_DIR}/${node}.server.keystore.p12"
    if [ -f "${KEYSTORE}" ]; then
        echo "  Skipping ${node} (keystore already exists)"
        continue
    fi

    echo "Generating keystore for ${node}..."

    # SAN config (compatible with both OpenSSL and LibreSSL on macOS)
    SAN_CFG=$(mktemp)
    cat > "${SAN_CFG}" <<SANCFG
[req]
distinguished_name = req_dn
req_extensions     = v3_req
prompt             = no

[req_dn]
CN = ${node}
OU = Kafka
O  = Kafka
C  = US

[v3_req]
subjectAltName = DNS:${node},DNS:localhost,IP:127.0.0.1
SANCFG

    # Private key + CSR
    openssl req -newkey rsa:2048 -nodes \
        -keyout "${SSL_DIR}/${node}.key" \
        -out    "${SSL_DIR}/${node}.csr" \
        -config "${SAN_CFG}"

    # Sign with CA, copy SANs into the cert
    openssl x509 -req -days ${VALIDITY} \
        -in       "${SSL_DIR}/${node}.csr" \
        -CA       "${SSL_DIR}/ca.crt" \
        -CAkey    "${SSL_DIR}/ca.key" \
        -CAcreateserial \
        -out      "${SSL_DIR}/${node}.crt" \
        -extensions v3_req \
        -extfile  "${SAN_CFG}"

    # Package as PKCS12 keystore
    openssl pkcs12 -export \
        -in      "${SSL_DIR}/${node}.crt" \
        -inkey   "${SSL_DIR}/${node}.key" \
        -certfile "${SSL_DIR}/ca.crt" \
        -name    "${node}" \
        -out     "${KEYSTORE}" \
        -passout "pass:${CERT_PASS}"

    # Clean up intermediates
    rm -f "${SAN_CFG}" "${SSL_DIR}/${node}.key" \
          "${SSL_DIR}/${node}.csr" "${SSL_DIR}/${node}.crt"

    echo "  ${KEYSTORE}"
done

echo ""
echo "Done. Files in ${SSL_DIR}:"
ls -1 "${SSL_DIR}"
