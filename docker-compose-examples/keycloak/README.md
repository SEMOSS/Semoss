# SAML login with Keycloak

Run a [Keycloak](https://www.keycloak.org/) login server next to SEMOSS and sign
in to SEMOSS through it with SAML. Keycloak starts with everything already
filled in: a realm, SEMOSS registered in it, and two people to sign in as.

This is for local testing. The passwords are in this folder and everything runs
over plain HTTP.

Keycloak runs in Docker, and SEMOSS runs either in Docker next to it, as in
[Start it](#start-it), or on your own Tomcat, such as one started from your IDE,
as in [With SEMOSS on your own Tomcat](#with-semoss-on-your-own-tomcat).

| Sign in as | Password | Keycloak group | In SEMOSS |
|------------|----------|----------------|-----------|
| `alice` | `alice` | `semoss-admins` | the first administrator |
| `bob` | `bob` | `semoss-users` | a regular user |
| `admin` | `admin` | - | none, this one is for the [Keycloak admin console](http://localhost:8180/admin) |

## Start it

Run everything from the `docker-compose-examples` folder, one level up. Ports
`8180` (Keycloak) and `9090` (SEMOSS) need to be free.

```bash
# once, if you do not have the shared network yet
docker network create semoss-net

# Keycloak. --wait returns when it is ready
docker compose -f keycloak/semoss-keycloak.yml up -d --wait

# SEMOSS with SAML login. the second -f adds it to the first
docker compose -f semoss-with-postgres.yml -f keycloak/semoss-saml.yml up -d
```

[semoss-with-postgres-minio.yml](../semoss-with-postgres-minio.yml) works as the
first `-f` too.

Keep both `-f` files on every later command, or SEMOSS comes back without SAML:

```bash
docker compose -f semoss-with-postgres.yml -f keycloak/semoss-saml.yml logs -f semoss
docker compose -f semoss-with-postgres.yml -f keycloak/semoss-saml.yml restart semoss
docker compose -f semoss-with-postgres.yml -f keycloak/semoss-saml.yml down
docker compose -f keycloak/semoss-keycloak.yml down
```

`down` keeps your data. Add `-v` to wipe it.

## Sign in

1. Open **http://localhost:9090/#/** and choose **SAML**. It takes you to
   Keycloak's login page.
2. Sign in as `alice` / `alice`.
3. You land on the SEMOSS home page. Open the menu at the top left: the name at
   the bottom is **Alice Admin**, put together from what Keycloak sent.
4. Open **Settings**. Alice is an administrator, so there is an **Admin Off**
   switch to turn on.

Always use `localhost` in the address. Keycloak only sends people back to the
addresses it knows.

**Signing in as someone else.** Sign out of SEMOSS. That signs you out of Keycloak
too, so choosing **SAML** asks who you are again.

**Going straight to Keycloak.** http://localhost:9090/Monolith/SpSSOServlet skips
the SEMOSS login page.

**Starting from Keycloak.** SAML logins can also begin at the login server, the
way an app tile does. Open
http://localhost:8180/realms/semoss/protocol/saml/clients/semoss.

**Alice on a SEMOSS you already use.** She becomes the administrator of a SEMOSS
that has no users yet. On one that has, an administrator can make her one under
**Settings > Member Settings**.

## How it works

1. The browser opens SEMOSS's SAML address, and SEMOSS sends it to Keycloak with
   a login request.
2. Keycloak checks the password, then has the browser post a signed message back
   to `http://localhost:9090/Monolith/saml/config/fedletapplication`.
3. SEMOSS checks the signature against Keycloak's certificate, along with who
   the message is for and when it expires.
4. SEMOSS reads the person's details out of the message and signs them in, adding
   them as a user the first time.

Signing out covers both sides, which SAML calls *single logout*. After SEMOSS ends
its own session, it sends the browser to Keycloak with a logout request, and
Keycloak sends it back to `http://localhost:9090/Monolith/saml/logout`. Signing out
at Keycloak ends the SEMOSS session through the same address.

Keycloak calls SEMOSS a *client*; SAML calls it a *service provider* (SP), and
calls Keycloak the *identity provider* (IdP).

These are the details Keycloak sends, and the setting in
[semoss-saml.yml](semoss-saml.yml) that says where each one goes:

| Keycloak sends | Example | Setting | Becomes the user's |
|----------------|---------|---------|--------------------|
| `uid` | `alice` | `SAML_ID`, `SAML_USERNAME` | id and username |
| `firstName`, `lastName` | `Alice`, `Admin` | `SAML_NAME: firstName+lastName` | name |
| `email` | `alice@semoss.local` | `SAML_EMAIL` | email |
| `groups` | `semoss-admins` | `SAML_GROUPS` | groups |
| `provider` | `SAML` | `SAML_PROVIDER` | the kind of group, which teams are matched on |

## Things to test

### Send everyone to Keycloak

By default people can use SAML or the SEMOSS login page. To send everyone who is
not signed in straight to Keycloak, set `SAML_FILTER` to `sp`:

```bash
SAML_FILTER=sp docker compose -f semoss-with-postgres.yml -f keycloak/semoss-saml.yml up -d
```

Opening http://localhost:9090/#/ now leads to Keycloak, and signing out ends on a
page with a link to sign in again. Run `up -d` again without `SAML_FILTER=sp` to go
back.

### Sign out from Keycloak

1. Sign in to SEMOSS as `alice` through SAML.
2. In another tab, open
   http://localhost:8180/realms/semoss/protocol/openid-connect/logout and confirm.
3. Reload SEMOSS: it asks you to sign in.

### Let people in by group

A SEMOSS team can take its members from a Keycloak group. With `SAML_TEAMS` on,
only people in one of those groups can sign in with SAML.

1. Sign in as `alice`, open **Settings**, and turn on **Admin Off**.
2. Open **Team Permissions** and choose **New Team**. Set **Members Come From** to
   **SAML** and **Name** to `semoss-admins`, the group Alice is in.
3. Turn it on:

   ```bash
   SAML_TEAMS=true docker compose -f semoss-with-postgres.yml -f keycloak/semoss-saml.yml up -d
   ```

4. Sign in as `alice`: it works. Sign in as `bob`: SEMOSS answers **403**, because
   his group `semoss-users` is not a team yet.
5. As `alice`, add a second team named `semoss-users`. Now `bob` can sign in.

Create Alice's team before turning it on, so that she can still get in.

### Add people, or change what Keycloak sends

In the [admin console](http://localhost:8180/admin), choose **Manage realms**, then
**semoss**.

- **Another person:** **Users > Add user**. Fill in the email and names, then set a
  password on the **Credentials** tab with **Temporary** off.
- **Another detail:** **Clients > semoss > Client scopes > semoss-dedicated** lists
  what is sent. After adding one, point the matching `SAML_` setting in
  [semoss-saml.yml](semoss-saml.yml) at its name.

These changes stay in Keycloak's data volume.

### See the SAML message

In the browser's developer tools, open the **Network** tab, turn on **Preserve
log**, and sign in. The request to `fedletapplication` carries a `SAMLResponse`,
which is base64 encoded XML.

## With SEMOSS on your own Tomcat

Keycloak runs in Docker as above, and SEMOSS runs on your own Tomcat at
`http://localhost:8080`, such as one started from your IDE. Run the commands from
the `docker-compose-examples` folder. They work on macOS, Linux and Git Bash.

1. Start Keycloak:

   ```bash
   # once, if you do not have the shared network yet
   docker network create semoss-net

   docker compose -f keycloak/semoss-keycloak.yml up -d --wait
   ```

2. Make SEMOSS's SAML settings:

   ```bash
   keycloak/setup-local-saml.sh
   ```

   This fills `keycloak/saml-local` with a copy of `keycloak/saml` that has the
   SEMOSS address `http://localhost:8080` and the folder's own path filled in,
   plus Keycloak's half of the settings, downloaded as `idp.xml`. Git ignores this
   folder. For SEMOSS at another address, pass it, as in
   `keycloak/setup-local-saml.sh http://localhost:8081`, and see
   [Using another port or host name](#using-another-port-or-host-name).

   Run it again after wiping Keycloak's volume, which gives Keycloak a new
   certificate, then restart Tomcat.

3. In the `RDF_Map.prop` your Tomcat reads, the file named by the `RDF-MAP`
   setting in Monolith's `web.xml`, set the two lines the script printed, with a
   tab after each name:

   ```
   SAML_PROP_LOC	/path/to/docker-compose-examples/keycloak/saml-local
   SAML_FEDERATION_LOG_PATH	/path/to/docker-compose-examples/keycloak/saml-local/debug/fedlet-output.log
   ```

4. In the `social.properties` next to it, set:

   ```
   saml_login true
   saml_id uid
   saml_username uid
   saml_name firstName+lastName
   saml_email email
   saml_groups groups
   saml_provider provider
   ```

5. In the [Keycloak admin console](http://localhost:8180/admin), choose **Manage
   realms > semoss > Clients > semoss > Advanced**. Set **Logout Service Redirect
   Binding URL** to `http://localhost:8080/Monolith/saml/logout`. Keycloak keeps
   one logout address for SEMOSS, so set it back to
   `http://localhost:9090/Monolith/saml/logout` to use the Docker SEMOSS again.
6. Restart Tomcat and open http://localhost:8080/Monolith/SpSSOServlet, or choose
   **SAML** on your SEMOSS login page. After you sign in, SEMOSS sends you to the
   page you came from, or to the `redirect` in `social.properties`.

On a SEMOSS that already has users, `alice` signs in as a regular user. To make
her an administrator, sign in with your usual administrator and turn it on for her
under **Settings > Member Settings**. SEMOSS keeps it from then on.

## Using another port or host name

The addresses have to match on both sides, so change them everywhere they appear:

| To change | Edit |
|-----------|------|
| SEMOSS, `http://localhost:9090` | `saml/sp.xml`, or on your own Tomcat the address you pass to `setup-local-saml.sh`; the SEMOSS addresses in `realm/semoss-realm.json`; `ports` and `REDIRECT` in the SEMOSS compose file |
| Keycloak, `http://localhost:8180` | `ports` and `KC_HOSTNAME` in `semoss-keycloak.yml`; `saml/idp-extended.xml`; `saml/fedlet.cot` |

Keycloak reads `realm/semoss-realm.json` only when it has no data yet, so wipe its
volume after editing that file:

```bash
docker compose -f keycloak/semoss-keycloak.yml down -v
docker compose -f keycloak/semoss-keycloak.yml up -d --wait
docker compose -f semoss-with-postgres.yml -f keycloak/semoss-saml.yml restart semoss
```

## Troubleshooting

When a login fails, SEMOSS's log has the reason:

```bash
docker compose -f semoss-with-postgres.yml -f keycloak/semoss-saml.yml logs semoss | grep SAML2Exception
```

On your own Tomcat, look for `SAML2Exception` in Tomcat's console.

| What you see | What to do |
|--------------|------------|
| SEMOSS or `setup-local-saml.sh` stops with `Keycloak did not answer` | Start Keycloak, then start SEMOSS or run the script again. |
| `The signing certificate does not match what's defined in the entity metadata` | Keycloak was wiped and made a new certificate. Restart SEMOSS, which reads it again. On your own Tomcat, run `keycloak/setup-local-saml.sh`, then restart Tomcat. |
| `Response's InResponseTo attribute is not valid` | The login was already used, or SEMOSS restarted in the middle of it. Start again from the SEMOSS login page. |
| Keycloak says `Invalid redirect uri` | Keycloak does not know the SEMOSS address. See [Using another port or host name](#using-another-port-or-host-name). |
| Keycloak says `Client not found` | Keycloak's realm does not have SEMOSS. Wipe Keycloak's volume, as above. |
| SEMOSS answers `403`, `User lacks permissions for this resource` | `SAML_TEAMS` is on and the person's group is not a team. See [Let people in by group](#let-people-in-by-group). |

For more detail, set `com.iplanet.services.debug.level` to `message` in
[saml/FederationConfig.properties](saml/FederationConfig.properties), restart
SEMOSS, sign in, and read the SAML library's own log:

```bash
docker exec semoss cat /opt/semosshome/saml/debug/libSAML2
```

On your own Tomcat, set it in `keycloak/saml-local/FederationConfig.properties`,
restart Tomcat, and read `keycloak/saml-local/debug/libSAML2`. Running
`setup-local-saml.sh` copies the file from `saml/` again, back to its usual level.

The first login prints a `NullPointerException` from `DebugImpl`, and the library
logs errors about a missing keystore. Both are normal here: they are about
optional files this setup does not use.

## Files

| File | What it is |
|------|------------|
| [semoss-keycloak.yml](semoss-keycloak.yml) | Keycloak |
| [semoss-saml.yml](semoss-saml.yml) | what SAML login adds to a SEMOSS example |
| [start-with-saml.sh](start-with-saml.sh) | runs when SEMOSS starts, and puts the SAML settings in place |
| [setup-local-saml.sh](setup-local-saml.sh) | makes `saml-local`, the SAML settings for SEMOSS on your own Tomcat |
| `saml-local/` | made by `setup-local-saml.sh`, and ignored by git |
| [realm/semoss-realm.json](realm/semoss-realm.json) | Keycloak's realm: the people, the groups, and SEMOSS as a client |
| [saml/](saml/) | SEMOSS's SAML settings, in the format of the OpenAM Fedlet library it uses |
