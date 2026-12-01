# SEMOSS

Shared vocabulary for the SEMOSS platform. Terms are listed once; use them exactly.

## Automation

**Automation**
A typed graph of nodes that the platform runs from a trigger, one node at a time.

**Node**
One step in an Automation. Each node publishes a single output under its output variable.

**API Request node**
A node that makes the call a REST engine defines and publishes the response. The node only supplies the engine's parameter values; the engine defines the request.
_Avoid_: REST node, HTTP node, webhook node.

**Function engine**
A registered, reusable callable resource. A Function engine is not an API Request.

**REST engine**
A function engine of subtype REST that holds one reusable call: where it goes (a base URL), how it signs in (an auth type and its secret), and what it sends (method, path, query, headers, body). Query, headers and form fields are rows that can be switched off, as in Bruno. Engines created before this existed keep working unchanged. Automations, the function.execute node and agents all use the same call and only supply its parameters.
_Avoid_: Connection.

**Parameter**
A value a call needs, written as a `{{placeholder}}` in the REST engine's request. It has a type, a description and an optional default; a parameter without a default is required.

**Auth type**
How a REST engine authenticates: none, bearer token, basic (username and password), or an API key sent in a named header. The secret is stored on the engine and never shown.

**API Response**
What an API Request node publishes: the status code, headers, and body. Every HTTP status code, including 4xx and 5xx, is a normal API Response, not a node failure. A request that never receives a response (timeout, unreachable host, blocked destination) is a node failure.

**Test request**
A one-off send of an API Request node's definition from the editor, before the Automation runs. It uses sample values for any references to other nodes' outputs.

**Allowed destination**
A host a REST engine is permitted to call: its own base URL's host. Internal addresses (loopback, link-local, private ranges) are blocked unless an administrator lists the host. When an administrator has set a domain allowlist, the host must also be on it.

**Credential header**
A header that carries a secret, such as `Authorization`, `X-Api-Key` or `Cookie`. It cannot be written into a REST engine's headers; the auth type is the place for a stored secret.

**Redirect**
A 3xx API Response. The node never follows it; the `Location` header is returned for the Automation to act on.
