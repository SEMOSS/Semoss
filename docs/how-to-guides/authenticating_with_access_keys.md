# Authenticating to SEMOSS with an Access Key and Secret Key

This guide shows an external service how to sign in to SEMOSS as an API user and run a test command. An API user has been set up for you in SEMOSS, and you should have been given two values for it:

- **Access key**: identifies your API user.
- **Secret key**: the password that goes with the access key. Treat it like any password: keep it out of source control and share it only with the people and systems that need it.

Every example below uses `https://<semoss-host>/Monolith/api` as the base URL. Replace `<semoss-host>` with the address of your SEMOSS server, and `<access key>` / `<secret key>` with the values you were given.

## How authentication works

Each request carries the keys in a standard HTTP Basic `Authorization` header:

```
Authorization: Basic base64(<access key>:<secret key>)
```

The access key takes the place of the username and the secret key takes the place of the password, so any HTTP client with Basic auth support builds this header for you. The first call signs you in and returns a session cookie; clients that keep cookies reuse that session on later calls.

## The test call

The examples all run the same command, `2+2`, to confirm that your keys work. This is only an authentication test: the actual commands for pulling the details you need will be discussed separately.

SEMOSS commands are sent to one endpoint:

```
POST https://<semoss-host>/Monolith/api/engine/runPixel
```

with two form fields:

| Field        | Value | Meaning                                         |
| ------------ | ----- | ----------------------------------------------- |
| `expression` | `2+2` | The command to run                              |
| `insightId`  | `new` | Runs the command in a new workspace (insight)   |

A successful call returns JSON like this (trimmed). The answer is in `pixelReturn[0].output`:

```json
{
  "insightID": "8b419eaf-df7d-4a7f-869e-8d7d59bbfde8",
  "pixelReturn": [
    {
      "pixelExpression": "2 + 2 ;",
      "output": 4,
      "operationType": ["OPERATION"]
    }
  ]
}
```

If you get `4` back, you are authenticated.

## curl

```bash
curl -X POST "https://<semoss-host>/Monolith/api/engine/runPixel" \
  -u "<access key>:<secret key>" \
  --data-urlencode "expression=2+2" \
  --data-urlencode "insightId=new"
```

`-u` sends the keys as HTTP Basic auth. Use `--data-urlencode` rather than `-d` for the expression: in a form body a bare `+` means a space, so `-d "expression=2+2"` would arrive as `2 2`.

## Python

This example uses the `requests` library (`pip install requests`).

```python
import requests

BASE_URL = "https://<semoss-host>/Monolith/api"
ACCESS_KEY = "<access key>"
SECRET_KEY = "<secret key>"

# a Session keeps the session cookie between calls
session = requests.Session()
session.auth = (ACCESS_KEY, SECRET_KEY)  # sent as HTTP Basic auth

response = session.post(
    f"{BASE_URL}/engine/runPixel",
    data={"expression": "2+2", "insightId": "new"},
    allow_redirects=False,
)
if response.status_code != 200:
    raise RuntimeError(f"Authentication failed (HTTP {response.status_code})")

result = response.json()
print(result["pixelReturn"][0]["output"])  # 4
```

### Python with the SEMOSS SDK

SEMOSS also publishes a Python SDK that handles sign in and the request format for you:

```python
# pip install ai-server-sdk
from ai_server import ServerClient

client = ServerClient(
    base="https://<semoss-host>/Monolith/api",
    access_key="<access key>",
    secret_key="<secret key>",
)
print(client.run_pixel("2+2"))  # 4
```

`ServerClient` signs in when it is created and raises an error if the keys are not accepted.

## Java

This example uses the HTTP client built into Java 11 and later, with no extra libraries.

```java
import java.net.CookieManager;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

public class SemossAuthTest {

    public static void main(String[] args) throws Exception {
        String baseUrl = "https://<semoss-host>/Monolith/api";
        String accessKey = "<access key>";
        String secretKey = "<secret key>";

        // HTTP Basic auth: base64 of "<access key>:<secret key>"
        String credentials = Base64.getEncoder()
                .encodeToString((accessKey + ":" + secretKey).getBytes(StandardCharsets.UTF_8));

        String form = "expression=" + URLEncoder.encode("2+2", StandardCharsets.UTF_8)
                + "&insightId=new";

        // the cookie manager keeps the session cookie between calls
        HttpClient client = HttpClient.newBuilder()
                .cookieHandler(new CookieManager())
                .build();

        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/engine/runPixel"))
                .header("Authorization", "Basic " + credentials)
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(form))
                .build();

        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IllegalStateException("Authentication failed (HTTP " + response.statusCode() + ")");
        }

        // prints the JSON response; "output":4 confirms the call worked
        System.out.println(response.body());
    }
}
```

To read the `output` value directly, parse the body with the JSON library you already use (Jackson, Gson, and so on).

## If authentication fails

When the keys are not accepted, SEMOSS answers with an HTTP `302` redirect to its login page instead of JSON. The Python and Java examples above report this as an error; with curl, add `-i` to see the status line. Check that:

- The access key and secret key are copied exactly, with no extra spaces or line breaks.
- The access key comes first and the secret key second.
- The base URL ends in `/Monolith/api`.

If it still fails, send us the HTTP status you received and the time of the attempt so we can check the server logs.
