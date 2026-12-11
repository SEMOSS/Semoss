# Runs INSIDE the freshly built image (mounted read-only, no network) before it is pushed.
# Proves the CAC, PostgreSQL, Bedrock and vendored-jar changes are really in the image, not just in the source tree.
# Invoked by the image build (CodeBuild buildspec and GitHub workflow); see README "Image smoke test".
set -eu
fail() { echo "SMOKE TEST FAILED: $1" >&2; exit 1; }

# 1. Client trust store. The image carries none: the deployment mounts the DoD PKI store at /run/secrets
#    (cac.piv.truststore.file in server.xml), and the entrypoint refuses to start without it unless CAC is switched off.
grep -q 'cac.piv.truststore.file' /opt/tomcat/conf/server.xml || fail "server.xml does not read the mounted CAC trust store"
[ ! -e /opt/fips/dod-clientauth.bcfks ] || fail "a baked-in DoD trust store sits next to the mounted one"
echo "ok: the connector reads a mounted CAC trust store (cac.piv.truststore.file); none baked into the image"

# 1b. The connector must actually ASK for a card: certificateVerification on the SSLHostConfig itself. A Connector-level
#     clientAuth is rejected by Tomcat at startup, and with neither the server never sends a certificate request.
/opt/semoss-python/bin/python -I -c "
import re, sys
t = re.sub(r'<!--.*?-->', '', open('/opt/tomcat/conf/server.xml').read(), flags=re.S)
m = re.search(r'<SSLHostConfig\b[^>]*>', t, flags=re.S)
sys.exit(0 if m and 'certificateVerification=' in m.group(0) else 1)" \
  || fail "server.xml's SSLHostConfig lacks certificateVerification, so the server would never request a CAC"
echo "ok: the HTTPS connector requests a client certificate (certificateVerification on the SSLHostConfig)"

# 2. CAC login is wired in and the FIPS UPN fix is compiled
WEBXML=/opt/tomcat/webapps/Monolith/WEB-INF/web.xml
grep -q "prerna.web.conf.CACFilter" "$WEBXML" || fail "CACFilter not in the deployed web.xml"
[ "$(grep -c -a fromByteArray /opt/tomcat/webapps/Monolith/WEB-INF/classes/prerna/web/conf/CACFilter.class)" -ge 1 ] \
  || fail "compiled CACFilter lacks the UPN fix"
echo "ok: CACFilter active, UPN fix compiled"

# 2b. The Jackson inside gremlin-shaded and the lz4 inside databricks-jdbc are the patched releases and still work
/opt/semoss-python/bin/python -I -c "
import glob, zipfile
L = '/opt/tomcat/webapps/Monolith/WEB-INF/lib/'
for jar, pom, want in (('gremlin-shaded-*.jar', 'META-INF/maven/com.fasterxml.jackson.core/jackson-databind/pom.properties', '2.18.11'),
                       ('databricks-jdbc-*.jar', 'META-INF/maven/com.fasterxml.jackson.core/jackson-databind/pom.properties', '2.21.7'),
                       ('databricks-jdbc-*.jar', 'META-INF/maven/at.yawk.lz4/lz4-java/pom.properties', '1.11.4')):
    assert 'version=' + want in zipfile.ZipFile(glob.glob(L + jar)[0]).read(pom).decode(), jar" \
  || fail "gremlin-shaded / databricks-jdbc still carry the unpatched Jackson / lz4"
cat > /tmp/V.java <<'JEOF'
import java.util.*;
import org.apache.tinkerpop.gremlin.structure.io.IoCore;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.*;
import org.apache.tinkerpop.shaded.jackson.databind.ObjectMapper;
import com.databricks.client.jdbc42.internal.jpountz.lz4.*;
public class V { public static void main(String[] a) throws Exception {
  if (!new ObjectMapper().version().toString().startsWith("2.18.11")) throw new Error("shaded jackson version");
  com.databricks.client.jdbc42.internal.fasterxml.jackson.databind.ObjectMapper dm = new com.databricks.client.jdbc42.internal.fasterxml.jackson.databind.ObjectMapper();
  if (!dm.version().toString().startsWith("2.21.7") || !dm.readTree("{\"a\":[1,2]}").get("a").get(1).asText().equals("2")) throw new Error("databricks jackson");
  TinkerGraph g = TinkerFactory.createModern(), h = TinkerGraph.open();
  g.io(IoCore.graphson()).writeGraph("/tmp/g.json"); h.io(IoCore.graphson()).readGraph("/tmp/g.json");
  if (h.traversal().V().count().next() != 6) throw new Error("graphson round trip");
  byte[] d = new byte[50000]; Arrays.fill(d, (byte) 7); LZ4Factory f = LZ4Factory.safeInstance();
  byte[] c = f.fastCompressor().compress(d), o = new byte[d.length]; f.fastDecompressor().decompress(c, o);
  if (!Arrays.equals(d, o)) throw new Error("lz4 round trip");
}}
JEOF
OUT=$(/opt/java/bin/java -cp '/opt/tomcat/webapps/Monolith/WEB-INF/lib/*' /tmp/V.java 2>&1) || { echo "$OUT" | tail -5 >&2; fail "patched Jackson / lz4 do not work"; }
echo "ok: gremlin-shaded carries Jackson 2.18.11; databricks-jdbc carries Jackson 2.21.7 and lz4 1.11.4; all round-trip data"

# 3. The config files are well-formed
/opt/semoss-python/bin/python -I -c "
import xml.dom.minidom as m
for f in ('/opt/tomcat/conf/server.xml', '$WEBXML'):
    m.parse(f)
print('ok: server.xml and web.xml are well-formed')"

# 4. The renderers are installed, wired in before Tomcat, and behave
PY=/opt/semoss-python/bin/python
[ -r /usr/local/bin/render_system_smss.py ] && [ -r /usr/local/bin/render_bedrock_models.py ] && [ -r /usr/local/bin/render_social_properties.py ] || fail "renderers not installed"
ENTRY=/usr/local/bin/semoss-entrypoint
awk '/render_system_smss.py/{a=NR} /render_bedrock_models.py/{b=NR} /render_social_properties.py/{d=NR} /exec \/opt\/tomcat\/bin\/catalina.sh run/{c=NR} END{exit !(a&&b&&d&&c&&a<b&&b<d&&d<c)}' "$ENTRY" \
  || fail "entrypoint does not run all three renderers, in order, before Tomcat"

SCRATCH=$(mktemp -d)
mkdir -p "$SCRATCH/db" "$SCRATCH/model"
cp /opt/semosshome/db/*.smss "$SCRATCH/db/"

# no settings: stays on embedded H2, no models
SEMOSS_SYSTEM_DB_DIR="$SCRATCH/db" SEMOSS_MODEL_DIR="$SCRATCH/model" $PY -I /usr/local/bin/render_system_smss.py >/dev/null
SEMOSS_SYSTEM_DB_DIR="$SCRATCH/db" SEMOSS_MODEL_DIR="$SCRATCH/model" $PY -I /usr/local/bin/render_bedrock_models.py >/dev/null
grep -q H2EmbeddedServerEngine "$SCRATCH/db/security.smss" || fail "renderer changed security.smss without settings"

# partial settings: must refuse
if env SEMOSS_SYSTEM_DB_DIR="$SCRATCH/db" CUSTOM_SECURITY_CONNECTION_URL=jdbc:postgresql://x/y CUSTOM_SECURITY_USERNAME=u CUSTOM_SECURITY_PASSWORD=p \
     $PY -I /usr/local/bin/render_system_smss.py >/dev/null 2>&1; then fail "partial PostgreSQL config was accepted"; fi

# full settings: every system database switches to PostgreSQL
set -- SECURITY:security LM:localmaster SCHEDULER:scheduler THEMES:themes USER_TRACKING:user_tracking MODEL_INFERENCE_LOGS:model_logs PROMPT:prompt_hub AUDITLOGS:audit_logs
for pair in "$@"; do
  p=${pair%%:*}; d=${pair##*:}
  export "CUSTOM_${p}_CONNECTION_URL=jdbc:postgresql://db.example:5432/$d" "CUSTOM_${p}_USERNAME=u" "CUSTOM_${p}_PASSWORD=smokeTestPw" "CUSTOM_${p}_DATABASE=$d"
done
SEMOSS_SYSTEM_DB_DIR="$SCRATCH/db" $PY -I /usr/local/bin/render_system_smss.py >/dev/null
for f in security LocalMasterDatabase scheduler themes UserTrackingDatabase ModelInferenceLogsDatabase PromptDatabase AuditLogs; do
  grep -q "RDBMS_TYPE	POSTGRES" "$SCRATCH/db/$f.smss" || fail "$f.smss was not switched to PostgreSQL"
done
echo "ok: system-database renderer switches all 8 databases and refuses a partial config"

# models: renders files with stable ids
SEMOSS_MODEL_DIR="$SCRATCH/model" BEDROCK_REGION=us-gov-west-1 \
  BEDROCK_MODELS='[{"name":"Smoke Model","model":"amazon.nova-pro-v1:0","kind":"llm"}]' $PY -I /usr/local/bin/render_bedrock_models.py >/dev/null
[ "$(ls "$SCRATCH/model" | wc -l)" -eq 1 ] || fail "bedrock renderer did not write exactly one model file"
echo "ok: Bedrock model renderer writes model definitions"

# a model flagged temperature=false carries the flag, so SEMOSS drops a caller's temperature for it
rm -f "$SCRATCH/model"/*
SEMOSS_MODEL_DIR="$SCRATCH/model" BEDROCK_REGION=us-gov-west-1 \
  BEDROCK_MODELS='[{"name":"No Temp","model":"us-gov.anthropic.claude-sonnet-5-5","kind":"llm","temperature":false,"reasoning":false}]' $PY -I /usr/local/bin/render_bedrock_models.py >/dev/null
grep -q "TEMPERATURE	false" "$SCRATCH/model/"*.smss || fail "temperature=false was not written to the model definition"
grep -q "REASONING	false" "$SCRATCH/model/"*.smss || fail "reasoning=false was not written to the model definition"
echo "ok: temperature and reasoning flags reach the model definition"

# access keys for CAC logins stay OFF unless a deployment opts in
cp /opt/semosshome/social.properties "$SCRATCH/social.properties"
SEMOSS_SOCIAL_PROPERTIES="$SCRATCH/social.properties" $PY -I /usr/local/bin/render_social_properties.py >/dev/null
$PY -I -c "import sys; sys.exit(open(sys.argv[1]).read() != open(sys.argv[2]).read())" /opt/semosshome/social.properties "$SCRATCH/social.properties" || fail "social.properties changed without any opt-in"
if grep -q "^cac_access_keys_allowed[[:space:]]*true" "$SCRATCH/social.properties"; then fail "CAC access keys are on by default"; fi
SEMOSS_SOCIAL_PROPERTIES="$SCRATCH/social.properties" SEMOSS_CAC_ACCESS_KEYS_ALLOWED=true $PY -I /usr/local/bin/render_social_properties.py >/dev/null
grep -q "^cac_access_keys_allowed[[:space:]]*true" "$SCRATCH/social.properties" || fail "opt-in did not enable CAC access keys"
echo "ok: CAC access keys are off by default and enabled only by explicit opt-in"

# a deployed app is served from this folder; the app user must be able to write there
[ -d /opt/tomcat/webapps/Monolith/public_home ] || fail "public_home folder is missing: deployed apps would never be served"
[ "$(stat -c %u /opt/tomcat/webapps/Monolith/public_home)" = "10001" ] || fail "public_home is not owned by the app user (10001)"
echo "ok: public_home exists and is owned by the app user"

# 5. The generated model init command really constructs a client against the FIPS endpoint
AWS_USE_FIPS_ENDPOINT=true PYTHONPATH=/opt/semosshome/py $PY - <<'PYEOF'
import genai_client
c = genai_client.BedrockClient(modelId="amazon.nova-pro-v1:0", region="us-gov-west-1")
assert c.client.meta.endpoint_url == "https://bedrock-runtime-fips.us-gov-west-1.amazonaws.com", c.client.meta.endpoint_url
e = genai_client.BedrockEmbedder(modelId="amazon.titan-embed-text-v2:0", region="us-gov-west-1")
print("ok: Bedrock clients construct and target the FIPS endpoint")
PYEOF
echo "ALL OVERLAY SMOKE TESTS PASSED"
