#!/bin/bash
#
# Starts SEMOSS with SAML login. semoss-saml.yml mounts this file and runs it in
# place of runCS.sh.
set -e

SEMOSS_HOME=/opt/semosshome
SAML_HOME="${SEMOSS_HOME}/saml"
WEB_XML="${TOMCAT_HOME}/webapps/Monolith/WEB-INF/web.xml"
DESCRIPTOR_URL="http://semoss-keycloak:8080/realms/semoss/protocol/saml/descriptor"

# SEMOSS's half of the SAML settings, in a folder this container can write to
mkdir -p "${SAML_HOME}/debug"
cp /opt/semoss-saml/* "${SAML_HOME}/"

# Keycloak's half: its addresses and the certificate that proves a login came
# from it. read on every start, so restarting SEMOSS picks up a new certificate
echo "Reading Keycloak's SAML settings from ${DESCRIPTOR_URL}"
if ! curl -sSf --retry 30 --retry-delay 2 --retry-all-errors -o "${SAML_HOME}/idp.xml" "${DESCRIPTOR_URL}"; then
	echo "Keycloak did not answer. Start it, then start SEMOSS again:"
	echo "  docker compose -f keycloak/semoss-keycloak.yml up -d --wait"
	exit 1
fi
# SEMOSS asks for a login without signing the request
sed -i 's/WantAuthnRequestsSigned="true"/WantAuthnRequestsSigned="false"/' "${SAML_HOME}/idp.xml"

# tell SEMOSS where the settings are
set_rdf_map() {
	sed -i "/^${1}[[:space:]]/d" "${SEMOSS_HOME}/RDF_Map.prop"
	printf '%s\t%s\n' "$1" "$2" >> "${SEMOSS_HOME}/RDF_Map.prop"
}
set_rdf_map SAML_PROP_LOC "${SAML_HOME}"
set_rdf_map SAML_FEDERATION_LOG_PATH "${SAML_HOME}/debug/fedlet-output.log"

# use Keycloak's groups as SEMOSS teams
if [ "${SAML_TEAMS}" = "true" ]; then
	sed -i '/<param-name>useSAMLGroupWhitelist</{n;s/false/true/;}' "${WEB_XML}"
fi

exec runCS.sh
