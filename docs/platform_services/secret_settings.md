# Secret settings

SEMOSS keeps the secrets in engine, project and RDF_Map settings out of what it shows and sends: the smss editor, the RDF_Map editor, log files, the audit trail, and error text.

## Which settings are secret

One rule, [SensitiveKeys](../../src/prerna/security/SensitiveKeys.java), decides from the key name. Names are compared without case or separators, so `SECRET_KEY`, `secretKey` and `secret-key` are the same name. A key is secret when:

- it is a listed name, such as `PASSWORD`, `API_KEY`, `OPEN_AI_KEY`, `AZ_PRIMARY_KEY`, `HEADERS` or `AUTHORIZATION`;
- it ends with `PASSWORD`, `PASSWD`, `PWD`, `SECRET`, `TOKEN`, `API_KEY`, `ACCESS_KEY`, `SECRET_KEY`, `PRIVATE_KEY`, `ACCOUNT_KEY`, `SERVICE_ACCOUNT_KEY`, `SERVICE_ACCOUNT_JSON`, `SPEECH_KEY`, `CREDENTIALS`, `CREDS`, `CONN_STRING`, `CONNECTION_STRING`, `SAS_URL`, `SESSION_ID` or `SALT`, so `SMTP_PASSWORD`, `SP_CLIENT_SECRET`, `MCP_AUTH_TOKEN` and `1_PASSWORD` are all secret; or
- it is named in the RDF_Map `SENSITIVE_KEYS` setting, a comma separated list:

```
SENSITIVE_KEYS	VENDOR_SIGNING_SEED,PARTNER_LICENSE
```

When you add a setting that holds a secret to an engine, give it a name the rule covers, such as `VENDOR_API_KEY`.

## Where secret values are hidden

| Where | What the user sees |
| --- | --- |
| smss editor (`GetEngineSMSS`, `GetProjectSMSS`, `GetDatabaseSMSS` and the admin versions) | Each secret key keeps its line, with `********` as the value, including values held in the secret store and values that run over several lines. Saving keeps the current value for a line that still shows `********` and saves any new value typed over it. |
| RDF_Map editor | `********` for every secret key, and for the secret store and keystore settings. |
| The console and the log files, the `MESSAGE` column of the server and audit log tables, and the `REQUEST` and `RESPONSE` of an engine call in the audit log table (`AUDIT_LOGS`) | `********` in place of each secret, as described under [logs](#logs). |
| Audit trail | `[REDACTED]` for the [recorded values](#recorded-values), for values under secret keys, for the [secrets with no key](#secrets-with-no-key), and for JDBC URLs. |
| Tomcat's access log | The hash of the session id in place of the session cookie, and the path of a request without its query string. |
| Error text | `[REDACTED]` in place of each secret and each cloud identifier, as described next. |

## Editing an smss

An engine's or project's owners, and admins in admin mode, edit its smss in the smss editor. The read reactors return the masked text (`smss`) and `smssHash`, the SHA-256 of the smss file's bytes and of the secret store's values in key order ([SmssEditCopy](../../src/prerna/engine/impl/SmssEditCopy.java)). With a secret store, a save changes the store and not the file, so the hash covers both. The server works the hash out from what is stored, never from the text the editor sends back, so the masking does not change it.

The save endpoints (`/e-{engineId}/updateSmssFile`, `/project-{projectId}/updateSmssFile` and the admin `auth/admin/engine/updateSmssFile` and `auth/admin/project/updateSmssFile`) take the edited text and that `smssHash`. Under the engine's or project's lock, the save goes through only while the smss is still as the editor read it, and its answer carries the new `smssHash`:

| The save | The answer |
| --- | --- |
| Made from the smss as it is now | 200 with `success` and the new `smssHash` |
| Made after someone else saved the smss, or after its secret store values changed | 409 with `errorMessage` and `errorCode` `SMSS_CHANGED`; the smss is not changed |
| Sent without `smssHash` | 400, asking to load the smss again |

The editor shows a 409 as "This SMSS changed since you opened it", keeps the user's text, and offers Load Latest, which first warns that the unsaved changes will be lost.

Every change SEMOSS makes to the values in an smss file goes through [SmssFile](../../src/prerna/engine/impl/SmssFile.java), from a save in the editor to a reactor that sets one value:

- **The text reads back exactly.** An smss is written as UTF-8, and an engine reads it as UTF-8, so text in any language can be typed as it is. A file that is not valid UTF-8 is read as ISO-8859-1, and its next change saves it as UTF-8.
- **A value is plain text.** A value set on its own is escaped by [PropertiesTextParser](../../src/prerna/query/parsers/PropertiesTextParser.java), so a backslash, a line break or a leading space is part of the value and never adds a line.
- **The other lines stay as they are.** [PropertiesTextEditor](../../src/prerna/query/parsers/PropertiesTextEditor.java) changes a whole entry, however many lines its value takes, and keeps every other line, comments included.
- **The file is always whole.** The new text replaces the file in one step, so the file holds either all of the old text or all of the new, and keeps its permissions.

## Error text

Error text is built from internal state: a provider's error body, a Python traceback, or a failed HTTP call that names its URL. SEMOSS removes secrets from it before it leaves the server, with two checks in [SecretRedactor](../../src/prerna/security/SecretRedactor.java):

1. **Recorded values.** Any [recorded value](#recorded-values) in the text is replaced.
2. **Secrets found without knowing their value.** The [secrets with no key](#secrets-with-no-key), the [values under a secret key](#values-under-a-secret-key), and JDBC URLs, which are replaced whole.

Each check reads the text as it was written, so what one of them finds never hides a secret from another.

Error text also leaves out the identifiers of the cloud deployment behind a call, which a provider's refusal names: AWS ARNs, such as the IAM user and the service control policy that denied a Bedrock call, and AWS account ids ([CloudIdentifiers](../../src/prerna/security/CloudIdentifiers.java)). They are not secrets, so the logs and the audit trail keep them for whoever fixes the access. Each kind of identifier is one pattern in that class.

Both checks run on:

- the error or warning result of every pixel, whichever way it is returned (`/runPixel`, websockets, MCP, the OpenAI compatible endpoints, Python calling a pixel) and in the insight recipe;
- task errors raised while rows are streamed;
- job error output, which includes the warnings and errors reactors log;
- agent run errors and tool errors;
- Monolith error responses built with `WebUtility.getResponse` (status 400 or more), which the REST resources' error helpers use, and the MCP and A2A JSON-RPC errors.

Normal results, such as file contents, query results and model answers, are what the user asked for from resources they can open, and are sent as they are.

## Logs

[MaskingPatternConverter](../../src/prerna/logging/MaskingPatternConverter.java) masks the [recorded values](#recorded-values), the [secrets with no key](#secrets-with-no-key) and the [values under a secret key](#values-under-a-secret-key) in everything a log line holds:

- the message;
- the stack trace of its exception, with the messages of its causes and suppressed exceptions. Each message is masked on its own, so every line of the stack trace stays.

A JDBC URL keeps its host and its other settings, so an administrator can tell which connection failed:

```
java.sql.SQLException: Login failed for jdbc:sqlserver://db1;user=app;password=********
```

The console and the log files get this from the `%maskMsg` pattern in `log4j2.xml`. `%maskMsg` writes the stack trace too, so a pattern has no `%ex` or `%throwable` next to it. The log tables call the same mask for each row. Code that logs an exception passes it to the logger as it is, as in `classLogger.error("Failed to connect: {}", e.getMessage(), e)`.

Some libraries, such as the PostgreSQL driver, log with `java.util.logging`, and Tomcat logs an error that escapes a servlet the same way. [logging.properties](../../src/logging.properties), which Tomcat reads from the web application, sends those lines to log4j, so they are masked and written with the rest. `log4j2.xml` decides their level too.

## Recorded values

When an engine or project opens, it records the values of its secret settings, from its smss and the secret store, in [SecretRedactor](../../src/prerna/security/SecretRedactor.java). The platform does the same with the secret settings of `RDF_Map.prop` and `social.properties` each time it loads them. For each value, these are recorded too:

- its JSON escaped and URL encoded forms;
- the token after `Bearer `;
- the secret values inside a JSON setting such as `HEADERS`.

The password in a URL of any other setting is recorded as well, as in `jdbc:mariadb://user:password@host`. Error text, the audit trail and the logs are checked against the recorded values. These are the exact strings that were loaded, so this works for any provider and any wording.

- A value has at least 8 characters to be recorded, since a shorter one matches ordinary words. A shorter one is found under its key or by how it is written.
- A value of up to 15 letters, such as the password `postgres`, is replaced where it stands on its own and left inside a longer word such as `org.postgresql.Driver`, where a mask would give it away.
- A database connection that is opened before it is saved as an engine has no recorded values. When it fails, [AbstractSqlQueryUtil](../../src/prerna/util/sql/AbstractSqlQueryUtil.java) masks the password of its URL in the error, because some drivers repeat that password with no key next to it.
- The text is read once, however many values are recorded ([RecordedSecrets](../../src/prerna/security/RecordedSecrets.java)).

## Secrets with no key

Some secrets can be told by how they are written, with no key next to them. Error text, the audit trail and the logs find them with [SecretShapes](../../src/prerna/security/SecretShapes.java):

| Secret | Example |
| --- | --- |
| The sign in of a URL | `https://user:password@host` |
| The sign in of an Oracle connection | `jdbc:oracle:thin:user/password@host` |
| A bearer token | `Bearer abc.def-123` |
| A JSON web token | `eyJhbGciOi...` |
| A private key | `-----BEGIN PRIVATE KEY-----` |

## Values under a secret key

Error text, the audit trail and the logs find the value of a secret key with one reader, [SecretValueFinder](../../src/prerna/security/SecretValueFinder.java). It reads the text once, from start to end, so a message of any size is checked in full. It finds a value written as:

| Written as | Example |
| --- | --- |
| An assignment, in a connection string or a pixel | `password=abc`, `API_KEY="abc"`, `apiKey=["abc"]` |
| A header | `Authorization: Basic abc` |
| JSON or a Python dictionary | `{"apiKey":"abc"}`, `{'api_key': 'abc'}` |
| JSON inside a string, at any depth | `{"detail":"{\"apiKey\":\"abc\"}"}` |
| A URL parameter | `?api_key=abc&user=1` |

- A list or an object under a secret key is hidden whole, so `"headers":{"X-Vendor":"abc"}` becomes `"headers":"[REDACTED]"`.
- The text under any other key is read too, so a password quoted inside a `message` or `detail` field is found.
- A value that is cut short is hidden to the end of the text.
- The request and response of an engine call are JSON, and each text in them is read on its own ([JsonBodyMasker](../../src/prerna/logging/JsonBodyMasker.java)). They stay JSON with the same fields, and a value cut short in one field leaves the next field readable.
- `true`, `false`, `null` and `None` stay, because they only say whether a secret is set.
- The mask is written in the quotes of its key, as in `"apiKey":"[REDACTED]"`.
- In a log message, and in the request and response of an engine call, the key of a `key: value` pair is in quotes, so a sentence such as `unexpected token: FROM` stays readable. The key of a header needs no quotes, as in `Authorization: Bearer abc`.
- The audit trail leaves out a whole text that has a secret in JSON inside a string.

## Model provider errors

When a model provider fails a call, the user gets its status code, what the code means, and a reference. This holds for a chat turn, embeddings, reranking, OpenAI decisions, TypeSafe evaluations and batch calls, and for each input of a multi modal embeddings call, whose `error` carries the message:

```
Error code: 403. The model provider denied access. Reference: 0190f6c2-5d1e-7b3a-9c41-2f8e6a0d7b15
```

The provider's own text can name accounts, users, resources and the policies that refused the call, so it goes to the server log under the same reference, with the client, model and traceback:

```
Model error 0190f6c2-5d1e-7b3a-9c41-2f8e6a0d7b15: an error occurred in the ... client with status code 403 for model ...
```

| Status code | What the user is told |
| --- | --- |
| 400 | The model provider rejected the request. |
| 401, 403 | The model provider denied access. |
| 404 | The model provider could not find the model. |
| 408, 504 | The model provider timed out. Try again in a moment. |
| 413 | The request is too large for the model provider. |
| 429 | The model provider is over its rate limit. Try again in a moment. |
| 5xx | The model provider failed. Try again in a moment. |
| Context overflow | The request is longer than the model can take. |

The Python clients return a provider's error as an error response (`provider_error_response` in [model_engine_exception.py](../../py/genai_client/text_generation/model_engine_exception.py)), and the engine turns it into this message: every client call of a Python model engine runs through [AbstractPythonModelEngine.runClientCall](../../src/prerna/engine/impl/model/AbstractPythonModelEngine.java), which calls [AbstractModelEngine.requireResult](../../src/prerna/engine/impl/model/AbstractModelEngine.java). The status code comes from the error the provider's library raised: the AWS, OpenAI and Anthropic errors are read by kind, and any other library's error by the HTTP status it carries, on the error or on its response. A timeout that carries no status is read as 504.

The message starts with `Error code: <code>.`, which the collaboration chat reads to show its one line summary of a failed turn.

## Project reactors

Custom reactors in a project run in a sandbox: [SemossClassLoader](../../src/prerna/util/SemossClassLoader.java) for the project's compiled classes, [SemossProjectJarClassLoader](../../src/prerna/util/SemossProjectJarClassLoader.java) for its jars, and [SemossJarClassLoader](../../src/prerna/util/SemossJarClassLoader.java) for its Maven dependencies. All three apply the same rules; the [project reactor sandbox](project_reactor_sandbox.md) page lists every rule with the test that guards it. Along with the sandbox's limits on reflection, files, environment variables, processes and the network, these keep platform state and secrets out of reach:

- `DIHelper`, `SystemEngineRegistry`, `SecretRedactor`, the secret store connectors in `prerna.io.connector.secrets`, `EngineCloneUtility`, which copies an engine with its stored secrets, [SmssFile](../../src/prerna/engine/impl/SmssFile.java), which changes an engine's or project's smss file, and [InternalUtility](../../src/prerna/util/InternalUtility.java) cannot be used, directly or through `Class.forName`. `InternalUtility` holds the helpers that act with the platform's own authority, including everything that reads or changes what `DIHelper` keeps, which only `prerna.util` can reach: the RDF_Map settings as a whole, the smss paths and ids of the engines and projects a server has registered, and the values the desktop tools keep in memory. It also holds loading and registering projects and engines from their smss, loading any user's asset project by id, syncing engine metadata to the local master database, reading an engine's smss through the socket server, compiling project Java, downloading a URL to a file, and changing folder permissions.
- Every platform class that requires an admin cannot be used: the classes whose name starts with `Admin`, such as the admin reactors, and `SecurityAdminUtils`.
- `Utility.getDIHelperProperty(key)` returns an RDF_Map setting, and null for every key the RDF_Map editor hides.
- `Utility.loadProperties` reads a file under the same path rule as `new File(...)`: inside the user's folder when `CHROOT_ENABLE` is on.
- An engine's settings (`getSmssProp()`, `getOrigSmssProp()`, `getSmssFilePath()`, `getProperty(key)`, `getConnectionUrl()`, `getDataSource()`) need `OWNER` on the engine, from a custom reactor as from every other caller, and a permission an engine gives an app or another engine never reaches them. A custom reactor that needs one harmless setting, such as a model's name, calls the getter for it. The query utility an RDBMS engine hands out builds SQL, and its user name, password and connection URL stay with the engine. See [engine access](engine_access.md).
- A method reference to a method the sandbox rewrites or refuses, such as `File::getAbsolutePath` or `System::getenv`, behaves exactly like the call it stands for. A method handle constant to one is refused when the class loads.

## Python in a model engine

`EnginePy` runs Python inside a Python model engine's own process, where the engine's settings are filled in. It requires the user to own the engine, the same as reading the engine's smss.
