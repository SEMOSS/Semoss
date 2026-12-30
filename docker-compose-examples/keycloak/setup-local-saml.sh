#!/bin/bash
#
# Makes the SAML settings for a SEMOSS on your own Tomcat, in saml-local next to
# this file: a copy of saml/ with the SEMOSS address and this folder's path filled
# in, plus Keycloak's half of the settings in idp.xml. Start Keycloak first, and
# run this again after wiping Keycloak's volume, which gives it a new certificate.
#
# Usage: keycloak/setup-local-saml.sh [SEMOSS address, default http://localhost:8080]
set -e

KEYCLOAK_DIR="$(cd "$(dirname "$0")" && pwd)"
SEMOSS_URL="${1:-http://localhost:8080}"
SAML_HOME="${KEYCLOAK_DIR}/saml-local"
DESCRIPTOR_URL="http://localhost:8180/realms/semoss/protocol/saml/descriptor"

mkdir -p "${SAML_HOME}/debug"
# the path as Java reads it: C:/... in Git Bash on Windows, the same path elsewhere
SAML_PATH="$(cd "${SAML_HOME}" && (pwd -W 2>/dev/null || pwd))"

# SEMOSS's half: its addresses, and where the SAML library keeps its files
cp "${KEYCLOAK_DIR}"/saml/* "${SAML_HOME}/"
sed -i.bak "s#http://localhost:9090#${SEMOSS_URL}#g" "${SAML_HOME}/sp.xml"
sed -i.bak "s#/opt/semosshome/saml#${SAML_PATH}#g" "${SAML_HOME}/FederationConfig.properties"

# Keycloak's half: its addresses and the certificate that proves a login came
# from it
if ! curl -sSf -o "${SAML_HOME}/idp.xml" "${DESCRIPTOR_URL}"; then
	echo "Keycloak did not answer. Start it, then run this again:"
	echo "  docker compose -f keycloak/semoss-keycloak.yml up -d --wait"
	exit 1
fi
# SEMOSS asks for a login without signing the request
sed -i.bak 's/WantAuthnRequestsSigned="true"/WantAuthnRequestsSigned="false"/' "${SAML_HOME}/idp.xml"
rm -f "${SAML_HOME}/sp.xml.bak" "${SAML_HOME}/FederationConfig.properties.bak" "${SAML_HOME}/idp.xml.bak"

echo "SAML settings for ${SEMOSS_URL} are in ${SAML_PATH}"
echo "Set these two in RDF_Map.prop, with a tab after each name:"
printf 'SAML_PROP_LOC\t%s\n' "${SAML_PATH}"
printf 'SAML_FEDERATION_LOG_PATH\t%s\n' "${SAML_PATH}/debug/fedlet-output.log"
