# AGENTS.md - SEMOSS

Rules for anyone, person or coding agent, changing this repository. Guides inside the source
tree add rules for their own packages, such as
[src/prerna/auth/access/AGENTS.md](src/prerna/auth/access/AGENTS.md) for permissions and
[src/prerna/reactor/automation/AGENTS.md](src/prerna/reactor/automation/AGENTS.md) for
Automation.

## A user is an id and a login type

A user id is unique only within its login type: `jdoe` with `NATIVE` and `jdoe` with
`MICROSOFT` are two different people, each with their own `SMSS_USER` row (`ID` and `TYPE`).
So a user is always the pair, stored and passed together, never the id alone:

- **Storing.** Wherever a user id is stored, its login type is stored beside it, in the same
  write. In a table that is a type column beside the id column, such as `USER_ID` and
  `USER_TYPE`, `USERID` and `TYPE`, or `CREATED_BY` and `CREATED_BY_TYPE`. A new id column
  comes with its type column in the same change, and every insert and update that writes the
  id writes the type. The same holds outside tables: JSON saved in a column or a file, a cache
  or map key, an audit record, and a job or recipe that later runs as the user. So no new row
  ever needs a fill to get its type.
- **Code.** Methods, records and maps that carry a user carry both, as two values or a
  `Pair<String, String>` of id and type. Take both from the same login: a login's
  `AccessToken` gives the id (`getId()`) and the type (`getProvider().getLabel()`), and
  `User.getUserIdAndType` gives the pair for each of a user's logins.
- **Reads.** A query for a user's rows matches the id and the type. For the signed in user,
  match any of their logins, as `AbstractSecurityUtils.getUserIdAndTypeFilter` does. A row with
  no type matches no login. A lookup given no type, because the caller does not know it,
  matches the id under any type, as `ModelInferenceLogsUtils.ownerCondition` does. The first
  admin's `SMSS_USER` row, registered with the id alone, matches the id under any type until
  they first sign in (`AbstractSecurityUtils.getLoginAccountFilter`).
- **Pixel and REST.** A reactor key, request or response that names a user takes or returns
  both, such as `userId` with `userType`.
- **The type's value** is the provider's label, such as `NATIVE` or `MICROSOFT`
  (`AuthProvider.getLabel()`), the value `SMSS_USER.TYPE` holds.

New code always keeps the pair. When a change works with a table, method or API that has only
the user id, it adds the type beside it.

## A reactor describes itself in its definition

A reactor tells its MCP tool, its help text and the SDKs what it does by overriding
`getReactorDefinition()` (`prerna.reactor.ReactorDefinition`). It calls
`super.getReactorDefinition()`, which starts from `keysToGet` and `keyRequired`, and adds
its description, its keys' descriptions and types, and its output:

```java
@Override
public ReactorDefinition getReactorDefinition() {
	return super.getReactorDefinition()
			.description("Stop the current execution of a pixel job")
			.key(ReactorKeysEnum.ID, "The id for the job")
			.key(PATHS_KEY, key -> key.list(String.class).description("The file paths"))
			.output(String.class, "Whether the job was stopped");
}
```

- **Metadata only.** `keysToGet` and `keyRequired` still decide how a call's inputs are read.
  The definition can say more, such as `key.required(true)`, without changing that.
- **Say which values a key takes.** A key whose reactor refuses some values says which it takes, with
  the methods named after JSON Schema's keywords, such as `key.minimum(1)`, `key.maxLength(100)` or
  `key.allowedValues(List.of("day", "week"))`. The reactor still checks the value. When it adjusts a
  value instead of refusing it, such as a limit it caps, the key's description says so.
- **No keys on purpose.** A reactor that takes no input says `.noKeys()`.
- **Admin reactors say so first.** A reactor only admins can run starts its description with
  `Admin Only: `, such as `"Admin Only: Returns every engine on the server, ..."`. A reactor that
  admins can run with extra access, but other users can run too, does not.
- **Parents describe only shared keys.** A parent's definition describes only the keys every
  reactor below it takes. Text several reactors share lives in the parent as a constant, such as
  `TEAM_ID_DESCRIPTION`, and each reactor describes the keys it takes with it. A reactor that does
  not take its parent's keys starts from `startDefinition()` instead of
  `super.getReactorDefinition()`. Describing a key a reactor does not take, or listing a key twice
  in `keysToGet`, is reported, with the class to fix, and fails the OpenAPI export.
- **Reading it.** Code that needs a reactor's description or a key's type calls
  `getReactorDefinition()`, not `getReactorDescription`, `getDescriptionForKey` or
  `getKeyTypeForMCP`.
- **Migrating.** Those three methods are deprecated. New code does not override them, and a
  change that touches a reactor still overriding them moves the values into
  `getReactorDefinition()`, as each method's javadoc shows, and deletes the old methods.

## A value goes into a pixel through PixelUtility.toPixelJson

Code that builds a pixel writes each value with `PixelUtility.toPixelJson`, never as a Gson or
org.json string or with quotes added by hand:

```java
String pixel = "SetProjectMetadata(project=[" + PixelUtility.toPixelJson(projectId) + "], meta=["
		+ PixelUtility.toPixelJson(meta) + "]);";
```

- **What it writes.** JSON: a string with JSON's escapes, a list as a pixel list, a map as a pixel
  map. Pixel reads a quoted value the way JSON does, so a backslash and the character after it
  are one escape and `"C:\\temp\\"` is the text `C:\temp\`. A `<` that starts a string is written
  as a unicode escape, so the value is never read as an encode block.
- **Own Gson settings.** Code whose values need its own Gson, such as Automation's explicit nulls,
  passes the tree: `PixelUtility.toPixelJson(gson.toJsonTree(value))`.
- **Encode blocks.** `"<encode>...</encode>"` carries text written by hand, such as code in a
  recipe step. The block is the whole quoted value: its opening tag right after the opening quote
  and its closing tag right before the closing quote. Each value can be its own block, and a tag
  anywhere else in a value is part of its text.
