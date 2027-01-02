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

## A path a caller sends goes through a shared method

A file path, a file name or an id that becomes part of a path can come from a caller: a reactor or
REST input, an agent, a remote service, or a file or table a user can write. It has to stay inside
the folder it is meant for. These methods check that, so new code calls one of them. It does not join
the value to a folder by hand and does not add a check of its own, such as a search for `..`:

| What you have | What to call |
| --- | --- |
| A caller's file to read, in a reactor | `AbstractReactor.getInsightFile` |
| Several of a caller's files to read, in a reactor | `AbstractReactor.readInsightFiles` |
| A place to save a caller's file, in a reactor | `AbstractReactor.getInsightFileToSave` |
| A place to save an export the user downloads, in a reactor | `AbstractReactor.getExportFile` |
| A file the insight exported, to send, download or delete it | `Insight.getExportFileLocation` |
| A file or folder in the insight, the user's assets or a project, for a reactor with a `space` input | `AbstractReactor.getSpaceFile`, or `UploadInputUtility.getFilePath` in an upload or storage reactor |
| A plot that a Python or R script saved in the insight folder | `AbstractReactor.takePlotImage` |
| An address in a page that an export renders, such as a picture or a frame | `AbstractReactor.exportCanLoad` |
| The address of a page to take a picture of, in a reactor | `AbstractReactor.requireScreenshotAddress` |
| An existing file in any other folder | `Utility.resolveContainedFile` |
| A path in any other folder that may not exist yet | `Utility.resolveWithin` |
| The same, where a leading slash or a blank path is the folder itself | `Utility.fileInFolder` |
| Each file found while going through a folder, to zip, search or upload it | `Utility.isLinkOutOfFolder` |
| A folder to list or search, or a file or folder to download, in a room, an insight or an assets folder | `FileSystemUtil.browseFileSystem`, `search` or `prepareAssetForDownload` |
| A path in an assets folder, for a user who may only have view access | `FileSystemUtil.resolveReadableAssetPath` |
| A folder to copy with everything in it | `FileSystemUtil.copyDirectory` |
| An address that a browser on the server opens | `Utility.isWebAddress` |
| A JDBC URL a caller sends | `CallerJdbcUrl.requireDatabaseServer`, or `CallerDatabase` when it can also open a database file in the insight folder |
| An H2 file a user uploaded | `H2FileCheck.requireUserCanOpen`, on a copy the user cannot change |
| A script that H2 wrote and a user could have changed, such as the one of a cached frame | `H2FileCheck.requireOnlyData`, for each statement right before it runs |
| The settings of an engine or a project to create or save, which can name files | `SmssFileSettingsGuard.requireUserCanCreate` or `requireUserCanSave`, and `requireUserCanOpenUpload` once the files of an uploaded zip are in place |
| A full path that something else opens just as it is written, such as a database driver | `Utility.isFullPathInFolder` |
| One name directly in a folder, such as an engine id | `Utility.childPath` |
| A file name that may carry folders, to keep only its last part | `Utility.baseName` |
| A path the server built, to tidy, compare or log | `Utility.normalizePath` |

```java
File source = getInsightFile(path);
File target = getInsightFileToSave(path);
File export = getExportFile(folder, fileName);
Path cached = Utility.resolveWithin(cacheFolder, path);
```

- **`normalizePath` is not a check.** Tidying a path is canonicalization, and checking that it stays in
  a folder is containment. `normalizePath` only does the first: an absolute path stays absolute, a
  folder joined with `../secret.txt` becomes a path beside the folder, and links are not looked at.
  Using it as the check is a path traversal bug.
- **What an insight path means.** It is relative to the insight folder. A leading slash is the root of
  that folder, not of the server.
- **What is refused.** A path or a symbolic link that leads out of the folder. The errors of the
  `AbstractReactor` methods do not name the folder on the server.
- **An export.** The folder is one in the insight folder. Folders the path names are made when they are
  missing.
- **What `space` means.** It names whose files the path is in: the insight when it is blank or
  `INSIGHT`, the user's own assets when it is `USER`, or else the project with that id. Pass whether the
  reactor changes something, since a project then asks for edit permission.
- **A value that goes into a script or a command.** Write it as text of that language, so it cannot end
  the text and add code: `RSyntaxHelper.quote` for R, `PyUtils.pyQuote` for Python, and
  `CmdExecUtil.quoteArgument` for a shell.
- **A folder a script can write to.** Treat what a Python or R script leaves there, or returns, like any
  other input from a caller. Choose the file's name in Java, and read the file with the methods above.
  When going through the folder, leave out what `Utility.isLinkOutOfFolder` finds.
- **A platform method that takes a server path as text.** A custom reactor can call it with any path.
  Add it to `SemossClassLoader.PLATFORM_PATH_ARGUMENTS`, so the path is looked up in the user's sandbox
  folder.
- **A page that an export renders.** Chrome, IText and Docx4j open what the HTML refers to by themselves,
  so each one asks `exportCanLoad` before it opens an address. Web addresses load, and a local file loads
  only from the insight folder. A renderer added later asks it too.
- **A case none of them covers.** Extend `Utility`, or `AbstractReactor` for reactors, with a test
  beside `UtilityUnitTests` or `AbstractReactorInsightFileUnitTests`, instead of writing the check in
  the class that needs it.

## A connector tool that changes something asks the user first

A connector reactor that writes, sends, shares or deletes declares that an agent asks the user before
running it:

```java
@Override
public Map<String, String> getMcpToolMetadata() {
	Map<String, String> meta = super.getMcpToolMetadata();
	meta.put(MCPUtility.SMSS_MCP_EXECUTION, MCPUtility.MCPExecution.ASK.getValue());
	return meta;
}
```

- **It covers the whole tool.** A reactor that reads and writes by its `action` asks for every action,
  so reading has a reactor of its own that runs right away, as `JiraGetComments` does next to
  `JiraComment`. A scheduled routine can only use one that runs right away.
- **The mail and calendar abstracts** declare it with `getExecution()` instead.
- **A tool that runs right away** is listed in `ConnectorReactorApprovalTest`, which fails for a new
  connector reactor that neither asks nor is on that list.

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

## An smss file is changed through SmssFile

Code that changes a value in an engine's or project's smss file calls `SmssFile`, under the lock
of that engine or project:

```java
ReentrantLock lock = EngineSyncUtility.getEngineLock(engineId);
lock.lock();
try {
	SmssFile.update(Path.of(engine.getSmssFilePath()), Constants.OWL, "Sales.owl");
	engine.getSmssProp().setProperty(Constants.OWL, "Sales.owl");
	ClusterUtil.pushEngineSmss(engineId);
} finally {
	lock.unlock();
}
```

- **Values are plain text.** `SmssFile` escapes them, so the caller never does.
- **Several changes.** `SmssFile.update` also takes a function in place of the key and value. It
  makes them all on a `PropertiesTextEditor`, and the file is written once.
- **The lock.** `EngineSyncUtility.getEngineLock` for an engine and
  `ProjectSyncUtility.getProjectLock` for a project, held for the file, the loaded properties and
  the push together, so two saves at once keep both changes. A new smss no one can use yet needs
  no lock.
- **Writing a new smss.** Each line is `PropertiesTextParser.format(key, value)`, never a key, a tab
  and a value joined by hand.

## A git repository is opened through GitRepoGuard

Everyone who can edit a project can also change its `.git` folder. Server code opens a repository with
`GitRepoGuard.open` and not with JGit's `Git.open`. It opens the folder's own `.git` folder and nothing
that folder points to: a link in the `.git` folder, or a setting that names another file such as
`include.path` or `http.cookieFile`, is an error. The hooks and filters a repository names run where a
user types git, in that user's sandbox, and not on the server.

A push, pull, fetch or clone on the server also gets `GitRepoGuard.requireNetworkAddress` as its transport
callback, so the other repository is on the network and not a folder of the server:

```java
try (Git git = GitRepoGuard.open(new File(versionFolder))) {
	git.push().setRemote("origin").setTransportConfigCallback(GitRepoGuard::requireNetworkAddress).call();
}
```
