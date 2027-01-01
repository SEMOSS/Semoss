# Permission Batch Model Package

This package holds the permission batch model: the classes that describe
changes to who can use a project, an engine or an insight, or to who is in or
manages a custom team, the problems found when they cannot be made, and the
rules that turn those problems into a permission method's own exceptions. On a
model, the same changes carry usage limits (see
[Usage limits on a model](#usage-limits-on-a-model)). On an engine or a
project, they also say which apps, agents and engines can use it (see
[An app's, agent's or engine's permission on an engine or project](#an-apps-agents-or-engines-permission-on-an-engine-or-project)).
It has no database code and no permission checks.

`docs/concepts/access_and_permissions.md` explains who can use what from the
start. Read it first if the words here are new.

The validating and saving live in `prerna.auth.utils.PermissionBatchUtils`,
with the classes only it uses: `PermissionBatchOptions`,
`PermissionAllowedChanges`, `PermissionBatchValidation` and
`PermissionChangeValidation`. All five are package-private, so nothing outside
`prerna.auth.utils` can turn on admin mode, build a batch validation, or save
one.

Every change to these permissions, from Bulk Access Management or from any
single or bulk permission method such as `SecurityProjectUtils.addProjectUser`,
is saved as a permission batch through `PermissionBatchUtils`.

## The classes

```
In prerna.auth.access (public)

What to change (the batches, also sent as JSON)
  PermissionBatch                    changes to one target, validated and saved together
    target: PermissionTargetResource what changes: a project, engine, insight, or a team's members or managers
    changes: PermissionChange[]
      action                         ADD, CHANGE or REMOVE
      subject: PermissionSubject     who: a USER or a TEAM, with an id and a type; a model's PUBLIC use or its MODEL total;
                                     or a GRANTEE: an app, agent or engine given a permission on an engine or a project,
                                     by its id and catalog type
      to: PermissionGrant            the access after an ADD or a CHANGE, with a model's usageLimit; unused for a REMOVE

What went wrong, and how a permission method reports it
  PermissionProblem                  why one change, or a whole batch, cannot be made: a code and a message
  PermissionBatchException           thrown when batches cannot be saved, with every PermissionProblem found
  PermissionErrorRules               the exception and message a permission method throws for each type of problem

In prerna.auth.utils (package-private, used only by PermissionBatchUtils)

How to save it
  PermissionBatchOptions             admin mode or not, who is notified, and each method's other choices

What validating a batch finds (built while saving; saving works from these)
  PermissionAllowedChanges           what the user may change on one target
  PermissionBatchValidation          a batch being validated: why it is blocked, if it is
    changes: PermissionChangeValidation[]
                                     each change being validated: what was read from it, and why it is blocked, if it is
```

- `PermissionTargetResource` says what changes. Use its factories: `project(id)`,
  `engine(id)`, `insight(projectId, insightId)`, `team(groupId)` for a custom
  team's members, and `teamManagers(groupId)` for its managers.
- `PermissionSubject` says whose access changes:
  `PermissionSubject.ofUser(id, type)` or `PermissionSubject.ofTeam(id, type)`.
  `type` is the person's login type (such as
  `NATIVE` or `MICROSOFT`; null on a project, engine or insight takes the type
  of the id's sole login) or the team's type. On a model, a subject of category `PUBLIC`
  or `MODEL`, with no id or type, is its public use or its total, which have
  only a usage limit. On an engine or a project,
  `PermissionSubject.ofGrantee(id, type)` is a grantee: an app or an agent, with
  the type `PROJECT`, whose custom reactors or runs use it, or an engine, with
  its catalog type, whose own code uses it.
- `PermissionGrant` is the access a change gives: a level, an end date, and on a
  model a usage limit (`usageLimit`, a `ModelUsageLimit`, or null for no limit
  defined). An add needs a level, and without an end date or a limit it never
  ends and has no limit. What a change leaves out stays as the subject has it
  when the options keep it: the level with `keepingLevels()`, the end date with
  `keepingEndDates()` and the limit with `keepingModelLimits()`. Bulk Access
  Management keeps all three. Without those options a change needs a level, and
  leaving out the end date or the limit clears it.
- `PermissionChange` ties an action, a subject and a grant together:
  `PermissionChange.add(subject, grant)`, `change(subject, grant)`,
  `remove(subject)`, or `forPeople(action, logins, grant)` for the same change
  to many people, each a user id and a login type. On a model, `new PermissionGrant(level, endDate)
  .withUsageLimit(limit)` gives the usage limit.
- `PermissionBatch` groups the changes to one target. A save can take many
  batches, and saves all of them in one transaction or none of them.
- `PermissionBatchOptions` (package-private, in `prerna.auth.utils`) says how a
  save behaves. See [Options](#options). A save takes any number of changes.
- `PermissionErrorRules` keeps a permission method's exceptions. See
  [Errors](#errors).
- `PermissionAllowedChanges` (package-private, in `prerna.auth.utils`) is what
  the user may change on one target: people, Author access, which teams have
  access, and whether only admins can give people access. It is read once for
  each batch, and `getPermissions` returns it as `allowedPermissionChanges`.
- `PermissionBatchValidation` and `PermissionChangeValidation` (package-private,
  in `prerna.auth.utils`) are a batch and its changes while they are validated,
  and what saving works from: the batch as sent is only read once. Each
  `PermissionChangeValidation` starts with the change as sent, gets the
  subject's id and type, the level and end date when the change is read, the
  subject's current level when it is validated, and a code and reason when it is
  blocked. A change that is not blocked is written from those values.
  `PermissionBatchValidation.problems()` lists every `PermissionProblem`, and
  `toResult()` is what `validateBatches` returns.
- `PermissionProblem` carries a `Code` to act on, the message to show, the
  batch's target, the change's index in its batch (null for the whole batch),
  and the subject's id, so a bulk method can list everyone with the same
  problem.
- `PermissionBatchException` is an `IllegalArgumentException`, which the
  endpoints answer with a 400. `getProblems()` returns every problem, the first
  one first.

## What each target takes

| Target resource type | Id | Subjects | Grant | Table |
|---|---|---|---|---|
| `PROJECT` | project id | people, teams, apps, agents and engines | level and end date; an app's, agent's or engine's level is `READ_ONLY` or `EDIT` | `PROJECTPERMISSION`, `GROUPPROJECTPERMISSION`, `ENGINE2ENGINEPERMISSION` |
| `ENGINE` | engine id | people, teams, apps and other engines; on a model also its public use and its total | level, end date, and on a model a usage limit for people, teams, apps and engines; only a usage limit for public use and the total; an app's or engine's level is `READ_ONLY` or `EDIT` | `ENGINEPERMISSION`, `GROUPENGINEPERMISSION`, `ENGINE2ENGINEPERMISSION`, and `MODELUSAGELIMIT` for the limits |
| `INSIGHT` | insight id, with `projectId` | people, teams | level and end date | `USERINSIGHTPERMISSION`, `GROUPINSIGHTPERMISSION` |
| `TEAM` | custom group id | people only | end date only | `CUSTOMGROUPASSIGNMENT` |
| `TEAM_MANAGERS` | custom group id | people only | none | `GROUPMANAGERS` |

- Levels are `OWNER`, `EDIT` and `READ_ONLY`. The UI calls `OWNER` Author.
  An endpoint checks each level it is sent before it calls a single or bulk
  permission method: `AccessPermissionEnum.requireValidLevelName` for one level,
  `requireValidLevelNameOnEachRow` for the rows of a bulk request, and
  `requireValidLevelId` for a team level sent as 1 to 3. Each refuses a missing or
  unknown level with an `IllegalArgumentException`, which the endpoint answers
  with 400. An edit that may leave the level out uses
  `requireValidLevelNameIfPresent` or `requireValidLevelNameOnEachRowIfPresent`.
  The reactors that ask for access (`RequestEngine`, `RequestProject` and
  `RequestInsight`) take a level's name or its id, through
  `requireValidLevelByNameOrId`, and refuse anything else.
  A lookup whose name ends in `OrReadOnly` never refuses, and reads an unknown
  level as `READ_ONLY`, so an endpoint or a reactor does not use one for a
  level it is sent.
- End dates are ISO dates and times with a zone, stored in UTC, or null for never.
  Access whose end date has passed is removed by `ExpiredAccessRemoval`, which
  every server runs once a minute from a random start, from every table above,
  with the usage limit on it. The audit trail records each
  removal with SEMOSS as the actor and the action `PERMISSION_EXPIRED`: a
  `PERMISSION_DELETE` for a grant, naming the person, team or app and the level,
  and a `GROUP_MEMBER_REMOVE` for a place in a team.
- Access ends at its end date, not when its row is removed. The filters that
  pick a person's grants, `AbstractSecurityUtils.getUserGrantsFilter`,
  `getLoginsGrantsFilter` and `getLoginGrantsFilter`, and the one that picks
  their teams' grants, `getUserGroupPermissionFilter`, leave out a row whose end
  date has passed. A query that decides what someone can use picks the rows with
  them rather than matching `USERID` itself. The lists of people without access
  to a project, an engine or an insight, which
  `AbstractSecurityUtils.getLoginsWithoutGrantFilter` picks, include a person
  whose access has ended, and the logins an admin action changes because they
  have access leave them out. So an admin action on everyone gives that person
  access as it does anyone without it, and one on the people with access leaves
  them alone. The lists of people a page shows for a project, an engine or an
  insight have the row, with its end date, until it is removed.
- An admin action that sets many grants to one level takes an optional end date
  for all of them: changing everyone with access, adding everyone, and giving
  one person every project, engine or insight (`SecurityAdminUtils`). Without
  one, each grant already in effect keeps the end date it has, and each new
  grant never ends.
- An edit of one named person, of a list of them, of a team, or of an app or
  engine takes a level, an end date or both, and keeps the one it does not give.
  So changing a level alone never makes temporary access last for good, and an
  end date can be set without sending the level. On a model, a usage limit can be
  sent alone too. An edit that gives none of them is refused ("does not say what
  to change. Send a permission, an end date or both."). A null or blank level is
  one that is not given, and an unknown one is refused. A null end date is one
  that is not given, and a blank one removes the end date. In the rows of the
  bulk engine methods the `endDate` key says whether one is given: a row without
  the key keeps the end date, and a row where it is null or blank removes it.
- An edit writes only what it gives, so an edit of the level and one of the end
  date made at the same time both hold. A screen sends only what the user
  changed, so saving a level never puts back an end date or a usage limit that
  someone else has changed since the screen was loaded.
- An end date has to be in the future. One that has passed is refused wherever
  an end date is given ("The end date X for user Y has already passed. Choose a
  later one.", `END_DATE_PASSED`). To end access now, remove it.
- An Author's access never ends: an owner is an owner until someone changes or
  removes them. Giving `OWNER` with an end date, or giving a person or a team
  who is an Author an end date, is refused (`AUTHOR_END_DATE`), and so is
  approving a request for `OWNER` with one. Making a person or a team with an
  end date an Author removes the end date with the same change. An Author's
  grant that carries an end date can have it removed, and any other change to it
  keeps the end date, so access never becomes lasting without someone choosing
  it.
- Access that has ended is in effect again once an edit moves its end date or
  removes it, at the level it had unless the edit gives one. A level alone is
  refused for a person or a team whose access has ended, whether or not the row
  is removed yet, since there is no access to change. For an app or engine a
  level alone gives the access anew, with no end date.
- Approving an access request follows the same rule for someone who has access
  already, and gives anyone else access that never ends unless the approval has
  an end date. A grant that has ended and is not removed yet does not keep its
  date: `PermissionBatchUtils.approvalChanges` gives that person access with no
  end.
- An endpoint reads the optional `endDate` of its form in Monolith. One that
  edits people's or a team's access or a team member's end date, sets an app's
  or engine's access, or approves access requests, uses
  `ResourceUtility.readEndDateOrRemoval`, which tells a blank one, which removes
  the end date, from one that was not sent. Every other endpoint uses
  `ResourceUtility.readEndDate`, which reads both as none. Both
  keep the `+` of an offset such as `+05:00`.
- Giving a person access to a project, an engine or an insight over a row of
  theirs that has ended, or has no level, replaces that row with one that has
  the new level and end date, so there is never a second one. When
  `ExpiredAccessRemoval` removes the row between the save's check and its write,
  the add, the approval of a request, or the edit that puts the access in effect
  again writes a new row in the same transaction, with the usage limit it keeps,
  which is removed with the row.
- A team's access, a place in a team, and an app's or engine's access that have
  ended count as none in the same way: a team is offered to what its access to
  has ended, and adding it, or a member whose membership has ended, replaces the
  row. `StoredAccess` reads one row's level and whether it is in effect.
- A person's grant is kept for one login: its user id and its login type
  (`USERID` and `TYPE`). On `TEAM` and `TEAM_MANAGERS` a person needs a login
  type, which must match an account. On `PROJECT`, `ENGINE` and `INSIGHT` a
  change that gives no type takes the type of the id's sole login; when the id
  has logins of several types the change is blocked as `LOGIN_TYPE_NEEDED`
  ("This user id belongs to more than one login type. Send the type."), which
  the endpoints answer with 400. The first admin, whose account has no login
  type until their first sign in, is changed by their id alone.
- Reads, writes and joins match a grant on its id and its login type together
  (`USERID = ? AND TYPE = ?`; `SecurityOwlCreator` relates `USERID` and `TYPE`
  to `SMSS_USER.ID` and `TYPE`). The first admin's rows have no login type
  until that person's first sign in, which gives the account and its rows the
  type of that login.
- A team subject always needs its type.
- `TEAM` takes `ADD`, `CHANGE` and `REMOVE`. Members have no level, so a
  `CHANGE` sets when their membership ends: `to.endDate`, or a blank one, or null
  in JSON, for never. The member keeps the date they were added.
  `SecurityGroupManagerUtils.editGroupMemberEndDate` saves one, and refuses a
  change that gives no end date at all.
- `TEAM_MANAGERS` takes only `ADD` and `REMOVE`; managers have no level and no
  end date to change.
- A model's `PUBLIC` use and `MODEL` total take only `CHANGE`, on an `ENGINE`
  target that is a model, with `to: {"usageLimit": ...}` and no level or end
  date. Making a model public is still `setEngineGlobal`.
- A team's grant on an engine keeps its `DATEADDED` when its level changes,
  since the order the teams are billed in depends on it.
- A `GRANTEE` subject is taken only on an `ENGINE` or a `PROJECT` target. Its
  type is the grantee's catalog type, `PROJECT` for an app or an agent. It takes
  `ADD`, `CHANGE` and `REMOVE`, a level of `READ_ONLY` or `EDIT`, never
  `OWNER`, an end date, and on a model a usage limit.

## Who can make a change

Outside admin mode, a user has only their own permissions, even when they are
an admin:

- editors of a project, engine or insight change people's access;
- only owners give or change Author access, and only owners change which teams
  have access;
- only owners of an engine change which apps and engines have access to it;
- only a custom team's managers change its members and its managers;
- anyone can leave a project or an engine when the method allows it.

Where those permissions come from, as
`PermissionBatchUtils.readPermissionAllowedChanges` reads them:

- On a project, an engine or an insight, every permission comes from the user's
  highest current level there (`CurrentPermissionLevel.levelIdOf`): given to them
  directly, or to a login provider group or a custom team they are in. An
  Author through a team is an Author. A grant, or a team membership, that has
  ended does not count, and neither does a row with no level. On an
  insight, an Author of its project is an Author of the insight.
- `CurrentPermissionLevel` is the one definition of that level.
  `SecurityProjectUtils.userCanEditProject` and `userIsOwner`, and the engine
  and insight versions, read it too, so every check in Semoss agrees with Bulk
  Access Management.
- Code that needs the level itself asks
  `SecurityEngineUtils.getCurrentUserEngineLevel` or
  `SecurityProjectUtils.getCurrentUserProjectLevel` for the signed in user: the
  endpoints that tell the UI the user's permission, the audit log report, and
  the access request reactors do. They add Read-Only on a public engine or
  project the user holds no grant on.
- For a person who is not signed in, known by an id and a login type,
  `CurrentPermissionLevel.levelIdOf(userId, userType, target)` reads their own
  grant and the grants of the custom teams they are in
  (`SecurityProjectUtils.getCurrentProjectLevelOfPerson` on a project). Sharing
  a project's dependencies with a person reads it, so a level a team already
  gives them is not given again.
- `SecurityEngineUtils.getUserEnginePermission` and
  `SecurityProjectUtils.getUserProjectPermission` read the person's own grant
  alone, by id and login type, when it has not ended, for the code that decides
  between giving access and changing it.
- A user who is not an owner cannot give themselves access or change their
  own, such as to move or drop its end date; they can only leave.
- On a model, only owners set usage limits: anyone's, their own included, team
  limits, the public use limit and the total. Editors still add people and
  change Read-Only and Editor access; their adds give no limit and their changes
  keep the limit as it is. See [Who may set a limit](#who-may-set-a-limit).
- The permissions are read from the rows as they are before anything is
  saved. The changes in the batches being saved never give the user
  permissions, even one that adds them to a team that has access.
- A user who can change nothing on the target is told only that, on each
  change, before the changes are read
  (`PermissionBatchUtils.blockForNoPermission`), so a malformed change gets the
  same answer. A team change says it needs an
  owner; anything else says it needs an editor.

Admin mode allows every change the batch's shape and the current rows allow.

## An app's, agent's or engine's permission on an engine or project

Two words name the two sides of it. The **grantee** is who receives the
permission: the app, agent or engine (`EngineGrantee`, `granteeEngineId`). The
**delegated permission** is what it receives: a level on the engine or project,
which the grantee uses in place of the signed in user's own
(`SecurityCachedAccessUtils.getDelegatedPermission`). Always write "delegated
permission" in full, since a chat can delegate a question to a person and a
Microsoft sign in has a delegated token.

An engine or a project can give an app, an agent (both projects) or an engine a
permission. An app's custom reactors use it in place of the signed in user's
own, so an app can insert into a database or add a file to a storage engine for
people who have no access to that engine themselves. An agent's runs use it the
same way, so an agent loads a skill or calls a model its users cannot open
(`AgentRunOperation`). Another engine's own code uses it too: a vector database
embeds with the model that gives it a permission, a guardrail asks the judge
model that gives it one, and a model runs the guardrail on its pipeline that
gives it one. `docs/platform_services/engine_access.md` describes the check
that reads it.

- The change is a `GRANTEE` subject on an `ENGINE` or `PROJECT` target: the
  grantee's id and its catalog type (`PermissionSubject.ofGrantee(id, type)`,
  with `PermissionSubject.PROJECT_TYPE` for an app or an agent), with a level of
  `READ_ONLY` or `EDIT` and an optional end date. The type is read ignoring case
  and must be a catalog type. A grantee is never an owner of an engine or a
  project, so their settings stay with their owners, and an engine or project is
  never given a permission on itself. A project's grant carries no usage limit
  (`INVALID_USAGE_LIMIT`). The one exception is a proxy vector database, which opens a copy of
  its target with the target's settings when the target gives it Editor
  (`ProxyVectorDatabaseEngine.requireEditorOnTarget`).
- On a model, the grant carries the grantee's limit in `usageLimit`, validated
  and written with the grant like a team's limit
  (`ModelUsageLimitKey.grantee(engineId, granteeEngineId, granteeEngineType)`,
  `LIMITTYPE` `ENGINE`, `SUBJECTTYPE` the grantee's catalog type): the App Limit
  for an app and the Engine Limit for an engine. Its shared rules are the
  grantee's overall amount and its other rules the amount for each user. It
  counts the calls the app's custom reactors, or the engine's own code, make to
  the model for people whose only way to it is that grantee, those with no grant
  of their own and none through a team: the engine proxy tells the model which
  app or engine is making the call (`RunningEngineCall.granteeMakingTheCall`),
  and `ModelUsageLimitResolver` adds the limit to that call's path after the team
  steps and before public use, as an `APP` or an `ENGINE` step, skipped for
  anyone with a grant. The single methods that take no limit keep the one the
  grantee has (`keepingModelLimits()`). Removing the grant, or deleting the
  grantee, removes the limit.
- `setEngineDelegatedPermission` and `setProjectDelegatedPermission` give a grantee
  its permission or edit the one it has. Giving one needs a level. An edit takes
  a level, an end date or both, like an edit of a person's, and keeps the one it
  does not give.
- Only the owners of the engine or project, directly or through a team, and
  admin mode make the change (`PermissionAllowedChanges.canChangeGrantees`).
  Where only admins give access to the engine or project, only admin mode adds
  an app, agent or engine.
- An add needs an app, or an engine of the catalog type given, that exists and
  has no permission on the target yet; a change or a removal needs one that has.
- The row is in `ENGINE2ENGINEPERMISSION` (`ENGINEID` and `ENGINETYPE`, the
  target giving it and its type, an engine's catalog type or `PROJECT`, and
  `GRANTEEENGINEID` and `GRANTEEENGINETYPE`), one for each target and grantee,
  kept unique by an index, with who gave it and when. A row with no
  `ENGINETYPE` is an engine's. Every read and write names the target's kind
  (`PermissionBatchUtils.granteeTargetCondition`,
  `SecurityEngine2EngineUtils.targetKey`), so an engine and a project with the
  same id never share a grant. A change keeps the date it was first given.
  Deleting an engine or a project removes the rows it gave and was given.
- The single methods are `SecurityEngineUtils.setEngineDelegatedPermission`,
  `removeEngineDelegatedPermission` and `getEngineDelegatedPermissions`, and
  `SecurityProjectUtils.setProjectDelegatedPermission`,
  `removeProjectDelegatedPermission` and `getProjectDelegatedPermissions`, with
  their admin mode versions on `SecurityAdminUtils`. Monolith's `/auth/engine`,
  `/auth/project`, `/auth/admin/engine` and `/auth/admin/project` endpoints of
  the same names call them, as its endpoints for people and teams call theirs.
- `getPermissions` on an engine or a project returns the apps, agents and
  engines it gives a permission to as `grantees`, each with its `subject`
  (`category` `GRANTEE`, `id`, `type`, `name`, the display name when it has one,
  and `subtype`, an engine's subtype or a project's type, `WORKSPACE` for an
  agent) and `access` (`level`, `endDate`, `usageLimit`), and
  `allowedPermissionChanges.canViewGrantees` and `canChangeGrantees`. Only the
  editors and owners of the engine or project, and admin mode, see them
  (`PermissionBatchUtils.canViewGrantees`); anyone else gets an empty list.
- `getPermissions` on a team's members gives each one's `access` with only the
  `endDate` of their membership, or null in it for never, which a `CHANGE` can
  send back as it is. A team's managers have no end date, so their `access` is
  null. `getPermissionsToCopy` gives a member's `source` and `target` the same
  way, so a copy into another team can keep the date.
- `getPermissions` on a project or an engine returns `receivedPermissions`, the
  other side of `grantees`: the engines and projects that give the app, agent or
  engine a permission, each with its `target` (`resourceType` `ENGINE` or
  `PROJECT`, `id`, `type`, `PROJECT` for a project, `name`, the display name
  when it has one, and `subtype`, a project's type for a project) and `access`
  (`level`, `endDate`, and on a model the `usageLimit` it gives), read by
  `SecurityEngine2EngineUtils.getEnginesGivingAccessTo`. It is changed only on
  the engine or project that gives it. The app's or engine's editors and owners, and admin
  mode, see it (`PermissionBatchUtils.canViewReceivedPermissions`,
  `allowedPermissionChanges.canViewReceivedPermissions`); anyone else gets an empty
  list.
- `SecurityAccessPermissionBatchUtils.getAllDelegatedPermissions` reads every
  grant on the engines and projects the user can edit, or on all of them in
  admin mode, for the Resource Delegated Access and All Resource Delegated Access pages
  in Settings
  (`PermissionBatchUtils.readAllGrants`): `grants`, each with `target`,
  `subject`, `access` and `canChange` (true for the target's owners and in admin
  mode), and `total`, for a `DelegatedPermissionQuery`: `search`, each side's
  kind (`targetKind`, `granteeKind`: `PROJECT` or `ENGINE`, so projects using
  projects, projects using engines and engines using engines list apart) and
  type (`targetType`, `granteeType`), and the page (`limit`, `offset`). Monolith serves it at
  `/auth/permissionBatch/getAllDelegatedPermissions` and
  `/auth/admin/permissionBatch/getAllDelegatedPermissions`. Changes from that
  page are ordinary batches, one for each target.
- The engine proxy reads the permissions in effect through
  `SecurityCachedAccessUtils.getDelegatedPermission(grantee, targetId, targetIsProject)`,
  which keeps them for 30 seconds and reads them again when
  `AccessChangeVersion.current()` changes, as it does after every save.

`test/prerna/auth/utils/EngineDelegatedPermissionUnitTests` covers these.

## Digital Twins

This section is about the Digital Twins a person shares. A person's own Digital
Twin is not one of them and has its own bullet at the end.

A Digital Twin is an agent that holds copies of its owner's emails, chats and
files, so it is shared with named people only, by its owners and in admin mode
alike. It is a project with the server-only metadata key
`SecurityProjectUtils.DIGITAL_TWIN_METAKEY`, which `AddDigitalTwin` writes
(`markDigitalTwin`) and `updateProjectMetadata` never sets or clears, whatever an
uploaded project's metadata file or a metadata reactor sends.

- **Teams.** `readPermissionAllowedChanges` reads `canChangeTeams` as false on a
  twin, with the reason "A Digital Twin can only be shared with named people",
  so every team change is refused and `getPermissions` tells the access screens
  to leave teams out. The mark is read only for someone who could change teams,
  so nobody else learns the project is a twin.
- **Everyone.** `SecurityProjectUtils` and `SecurityAdminUtils` refuse to make a
  twin public, discoverable or a template, or to mark it as having its own login
  page, which would serve its portal to signed out visitors
  (`requireNotDigitalTwin`), and to give
  everyone access to it (`grantNewUsersProjectAccess`, `addAllProjectUsers`);
  `grantAllProjects` leaves twins out. `CreateAppFromTemplate` does not clone one.
- **People.** People are added and removed as on any project, and an add can
  carry an end date, after which `ExpiredAccessRemoval` takes the access away
  on its next pass, a minute apart. Who a twin is shared with is its owner's
  to know: `getProjectUsers`, `getProjectUsersCount` and
  `getProjectUsersNoCredentials` need edit access on a twin, not view access
  (`userCanSeeProjectPeople`), and someone it is only shared with gets the
  refusal a project they cannot view would get.
- **Its rules at chat time.** `AgentConfigLoader` reads the mark for every run
  that has a user (`AgentConfig.isDigitalTwin`, with its creator's name from
  `SecurityProjectUtils.getProjectCreatorName`), and the SEMOSS harness then
  adds `CollaborationPrompts.twinPrompt` after the twin's own instructions:
  it is an AI and not its owner, it answers about its owner only from its
  files, and it names the files it used. The owner cannot write these away.
  `isDigitalTwin` throws when the mark cannot be read, so the run fails
  sooner than start without them.
- **A guest in the chat of whoever asks it.** A twin's instructions, skills
  and toolboxes are its owner's, so in a Collaboration chat the harness hands
  it none of what the person chatting has: no Collaboration tools, no person
  lookup and no sub-agent, which would be handed those tools in its place.
  `HarnessToolExecutor.twinRefusal` refuses the same tools by name, since a
  tool left off the list can still be called. It starts from the general
  harness prompt, is told the name of the person chatting and nothing
  Collaboration keeps for them (no profile, memories, routine preferences, or
  the name and persona sections of their own Digital Twin),
  gets none of their assistant skills, and no after-run hook runs, so nothing
  from the chat is learned or filed in their account. The one exception is
  the file tools of its owner's own chat, below. Do not hand a twin a tool that
  reads or acts for the person chatting.
- **Its index.** `WorkIndexTwinFiles(project)` describes the twin's files for
  its chats (`WorkTwinIndex`). It is refused for anyone who cannot edit the
  project, and with the same answer for a project that is not a twin, so
  only someone who can change a twin learns that it is one. Each pass first
  takes out the `placeholder.txt` the file explorer left in any folder of the
  twin's files that now holds a file (`WorkTwinFiles.tidy`).
- **Active personas.** `PersonaWorkspaces` checks `COLLAB_PERSONA_MAX_ACTIVE`
  on creation, reactivation and startup. The default is five per creator.
  Set it to `-1` for unlimited active personas.
- **How much it holds.** `COLLAB_PERSONA_MAX_STORAGE_MB` limits the combined size of
  one twin's files (`public/`) to 100 MB by default. Set it to `-1` for unlimited
  storage. `WorkTwinFiles.requireRoom` refuses a file
  that would take them past it, and every way a file gets into a project asks
  it: `Copy`, the upload endpoint, `CopyAppAsset`, `UnzipAppAssetFile` and the
  adds from a chat and from notes. A new way to put a file into a project
  asks it too. A project that is not a twin has no cap, and a twin already
  past it keeps its files. `WorkMeasureTwinFiles(project)` says how full a twin
  is and how much each file holds, from the same count, and is refused as the
  index is: only someone who can change a twin learns that it is one and what
  it holds.
- **Its owner's own chat.** `AgentConfigLoader` also reads whether the person
  running a twin created it (`SecurityProjectUtils.isProjectCreator`,
  `AgentConfig.isDigitalTwinOwnChat`). The twin is then told it is talking to
  the person it answers about. The root of their Collaboration chat can propose
  `SaveToDigitalTwin` to copy a file from that room or `RemoveFromDigitalTwin`
  to delete one exact shared document from that twin. Each action waits for
  its owner's approval. Both reactors resolve the twin from the chat and
  require its creator to retain edit access. The approval is bound to the room
  and twin that requested it. Removing a copy leaves the source in place.
- **Its owner's persona.** A person keeps one persona (`WorkTwinPersona`,
  table `BRAIN_PERSONA`): how they sound, how they decide and what a twin must
  leave to them. The twins they share are given it, and so is their own
  Digital Twin, below. Only its owner reads or writes it
  (`WorkGetTwinPersona`, `WorkSaveTwinPersona`, `WorkDeleteTwinPersona`); the
  people a twin is shared with never get it from a reactor, though a twin can
  be talked into quoting what it was told. `AgentConfigLoader` puts it on the
  run (`AgentConfig.getDigitalTwinPersona`) and the harness adds it between
  the twin's own instructions and its rules, which then let the twin write in
  that voice and give its read of its owner's views
  (`twinPrompt(..., hasPersona)`). It goes only to a twin whose creator is on
  record with their login type, can still edit the twin, and has not switched
  it off there (`WorkSetTwinPersona`, creator only). Any failure to read it
  means a run without it, never a failed run. Do not put it into the twin's
  own instructions: whoever is chatting can replace those through their room.
  The same persona also reaches runs made as its owner, and only as them, by
  two paths that one switch turns off (`WorkSetAssistantPersona`).
  `GetWritingStyle` (`BrainGetWritingStyleReactor`) adds the sections a draft
  reads (`WorkTwinPersona.forAssistant`) to its result for the signed-in
  person, whichever agent calls it in their Collaboration chat or routine. And
  the prompt of their own chat with the Collaboration Agent, their own Digital
  Twin below, gets the sections it thinks with
  (`WorkTwinPersona.forMainTwin`). A shared twin is a guest and is never handed
  that tool or that section, so the persona of whoever is chatting cannot
  reach it.
- **Avatars.** Where `COLLAB_AVATAR_GENERATION_ENABLED` is true,
  `WorkGenerateTwinAvatar` makes avatar options with the image model in
  `COLLAB_AVATAR_ENGINE_ID` for anyone in Collaboration, with no catalog check
  on that model: it takes no engine key, so nobody chooses the model, and the
  model's usage limits still apply. Do not add an engine key to it. The reactor
  refuses when the setting is off; hiding the button is not the check.
- **A person's own Digital Twin.** Every person in Collaboration has one, and it
  is none of the above: not a project, no mark, nothing to share. It is the
  seeded Collaboration Agent (`Constants.AGENT_COLLABORATION`) as that person
  sees it in their own chats, under a name and a picture they choose
  (`WorkMainTwin`, columns `TWIN_NAME` and `TWIN_IMAGE` of `BRAIN_PERSONA`).
  Both are kept per owner id and login type, and are read (`BrainGetSettings`,
  key `mainTwin`) and written (`WorkSaveMainTwin`) for the signed-in person
  only, in admin mode alike: no reactor takes another person's id. At chat time
  `AgentConfigLoader` sets `AgentConfig.getMainTwinPrompt` only when the run
  has a user, the agent is the Collaboration Agent, the room is that person's
  chat (`CollaborationRunMode.isChat`) and it is not a sub-agent's room
  (`AgentSubAgentRegistry.ROOM_OPTION_PARENT_ROOM_ID`), and the harness adds it
  at the root of the run, after the agent's and the room's instructions: who it is
  (`CollaborationPrompts.mainTwin`), then the persona sections it thinks with.
  No other agent in the chat, no unattended routine run, no sub-agent and no
  shared twin gets it. A name or a persona that cannot be read is left out,
  never a failed run. Do not mark it as a twin, which would take its tools
  away, and do not hand its name or persona sections to any other run.

`test/prerna/auth/utils/DigitalTwinUnitTests` covers these, with
`AgentPromptCompositionUnitTests` for the chat-time rules,
`TwinGuestUnitTests` for the tools a twin is refused,
`WorkIndexTwinFilesReactorUnitTests` for who may run the index,
`WorkMeasureTwinFilesReactorUnitTests` for who is told how full a twin is,
`WorkTwinFilesUnitTests` for the placeholders, the cap and the owner's own
chat, and
`WorkMainTwinDbUnitTests`, `WorkSaveMainTwinReactorUnitTests`,
`WorkTwinPersonaDbUnitTests` and `SemossAgentPromptUnitTests` for a person's
own Digital Twin.

## Who can call it

`PermissionBatchUtils` is package-private, so nothing outside
`prerna.auth.utils` can save a permission change except through these public
entry points:

- `SecurityAccessPermissionBatchUtils`, Bulk Access Management's methods:
  `readBatches`, `validateBatches`, `saveBatches`, `getPermissions` and
  `getPermissionsToCopy`, and on a model `getUsageLimitPath` and
  `getMyUsageLimitPath`. Monolith's `PermissionBatchResource`
  (`/auth/permissionBatch`) and `AdminPermissionBatchResource`
  (`/auth/admin/permissionBatch`) call them, and the semoss-ui SDK mirrors these
  classes in `libs/sdk/src/api/access.ts`.
- `EffectivePermissionUtils.getEffectivePermissions`, which shows everyone who
  can use a project or engine and where their access comes from.
- The single and bulk permission methods of `SecurityProjectUtils`,
  `SecurityEngineUtils`, `SecurityInsightUtils`, `SecurityAdminUtils`,
  `AdminSecurityGroupUtils`, the `SecurityGroup*Utils` and
  `SecurityGroupManagerUtils`.

Copying who can use one project, engine or insight to another is done in Bulk
Access Management: the copied people are staged in the batch, where the user
sees and settles every difference, and saved with the rest of it. There is no
other way to copy access.

Denying access requests changes no one's access, so it is not a batch, but it
goes through `PermissionBatchUtils.denyRequests` all the same: the same
permissions (`readPermissionAllowedChanges`, so only owners, directly or through
a team, can deny), the same `PermissionErrorRules`, and the request rows
written in one transaction. That transaction also reads back the requesters of
the requests it denied, which `denyRequests` returns; the project and engine
methods notify them from those rows once it has committed.

Approving and denying touch only the target's own access requests: a request
id of another project, engine or insight is left as it is, and is not
returned or recorded as denied.

A user reads and withdraws their own waiting request on a project or an engine
(`GetMyProjectAccessRequest`, `WithdrawMyProjectAccessRequest`,
`GetMyEngineAccessRequest`, `WithdrawMyEngineAccessRequest`, through
`SecurityProjectUtils` and `SecurityEngineUtils` `getUserWaitingAccessRequest`
and `withdrawUserAccessRequest`). Withdrawing changes no one's access either, so
it is not a batch: it marks the user's waiting request `WITHDRAWN`, matched on
any of their logins by id and login type together, and keeps the row. Asking
again marks the waiting request `OLD` and adds the new one, so a user has at
most one waiting request on each project or engine.

A person's account in `SMSS_USER` is kept for one login too: an id that
signs in with two login types has two accounts, and admin, publisher and
exporter rights are read from the account of each signed in login
(`AbstractSecurityUtils.getUserAccountsFilter`). Every account is made with a
login type, except the first admin's (`SecurityUpdateUtils.registerInitialAdmin`),
which keeps an empty type until the person first signs in, and holds for its id
under any login type until then.

Admin mode is proven only by holding `SecurityAdminUtils` or
`AdminSecurityGroupUtils` from their `getInstance(user)`, which returns null
for anyone who is not an admin. The admin entry points take those utilities,
or are their instance methods. No public method takes `PermissionBatchOptions`,
or a flag that turns on admin mode, from its callers.

## How a save works

Take
`SecurityProjectUtils.removeProjectUsers(dana, [("alice", "NATIVE"), ("bob", "NATIVE")], "sales-app")`,
where Dana edits the project, Alice has Read-Only access and Bob has none.

1. **The method describes the save.** It calls
   `PermissionBatchUtils.saveChanges(user, target, changes, options, errors)`
   with `PermissionTargetResource.project("sales-app")`,
   `PermissionChange.forPeople(REMOVE, [("alice", "NATIVE"), ("bob", "NATIVE")], null)`
   (one REMOVE for each login), `PermissionBatchOptions.userMode()`, and
   `new PermissionErrorRules().illegalArgumentWithIds(NO_ACCESS, "...")` and its
   other rules.
2. **`saveChanges` wraps the changes in a `PermissionBatch`** and calls
   `PermissionBatchUtils.save`. `save` gets the options but not the error rules:
   it reports problems as codes, and only `saveChanges` turns them into the
   method's own exception.
3. **`save` validates the batch.** `validateBatch` makes a
   `PermissionBatchValidation`, reads Dana's `PermissionAllowedChanges` on the
   project (`readPermissionAllowedChanges`), reads each change
   (`readChangeFields`), reads the access Alice and Bob have now
   (`readStoredAccessByLogin`: each login's highest level among its rows, and
   whether one of them gives access now), and validates each `PermissionChangeValidation`
   (`validatePersonChange`).
   Removing Alice is fine. Removing Bob is blocked with `NO_ACCESS`, since he
   has no access to remove.
4. **`save` stops before writing anything.** It collects every
   `PermissionProblem` and throws a `PermissionBatchException`, so Alice is not
   removed either.
5. **`saveChanges` turns the problems into the method's exception.**
   `PermissionErrorRules.toException` finds the `NO_ACCESS` rule and throws
   "Attempting to modify user permission for the following users who do not
   currently have access to the project: bob".

When no change is blocked, `save` adds Microsoft directory accounts for anyone
who needs one, validates again, writes every change in one transaction, and
once it has committed records the audit trail (`PermissionBatchAudit`) and
sends the notifications, and the error rules are never used. Each notification
is written on its own, so one that fails is logged and does not undo the save,
and a save that fails sends none.

A notification says what the person can do now and when it ends. An add, a
change of level (`PERMISSION_CHANGE`), a change of the end date alone
(`END_DATE_CHANGE`) and an approved request carry the end date in effect after
the save as `user_enddate`: a UTC ISO date and time, an empty string when the
change removed the end date, or null when the access never ended and still does
not. A change that leaves the level and the end date as they were, such as one
of a usage limit, notifies nobody. The email about an approved request has the
same date on its "Access Ends" line.

The audit trail gets one event per change of access, or a summary the caller
records when the options say `withSummaryAudit()`. The event of a change of a
grant or of a team membership says when it ends (`endDate`) or that it never
does (`neverEnds`), and neither when the end date is kept. There is also one
`USAGE_LIMIT_UPDATE` event per usage limit a change sets, changes or removes,
summary or not. A database failure rolls the transaction back, and `saveChanges`
reports it as a `WRITE_FAILED` problem.

Bulk Access Management takes the same path from step 3, through
`SecurityAccessPermissionBatchUtils.saveBatches`, which calls `save` with
`PermissionBatchOptions.bulkAccessManagement(...)`. With no error rules, its
callers get the `PermissionBatchException` with every problem, and
`validateBatches` returns, for each change, whether it is allowed and why not.

Batches sent as JSON use these classes' field names:

```json
[{"target": {"resourceType": "PROJECT", "id": "abc"},
  "changes": [{"action": "ADD",
               "subject": {"category": "USER", "id": "jdoe", "type": "NATIVE"},
               "to": {"level": "EDIT", "endDate": null}},
              {"action": "CHANGE",
               "subject": {"category": "USER", "id": "asmith", "type": "NATIVE"},
               "to": {"level": "READ_ONLY"}}]}]
```

In a `CHANGE`, `to` holds only what changes. `readBatches` goes by whether a
field is there: a field that is left out stays as the subject has it, and
`"endDate": null` and `"usageLimit": null` remove the end date and the limit.
The second change above sets only the level, whatever end date asmith has by
then. A change with none of the three is refused, and so are a change of a
team member with no `endDate` and one of a model's public use or total with no
`usageLimit`, which are the one thing each can change.

## Options

`PermissionBatchOptions` lives in `prerna.auth.utils` and is package-private,
so only that package's permission methods and
`SecurityAccessPermissionBatchUtils` build it.
It starts from one of three factories, then turns on what a caller needs:

| Factory | Used by | What it does |
|---|---|---|
| `bulkAccessManagement(adminMode)` | Bulk Access Management | Notifies every add and change, takes only a level's name as a level, keeps the level, the end date and the usage limit a change does not give, checks the admin-only add settings, and in admin mode checks that the target exists |
| `userMode()` | The single and bulk permission methods | Notifies nobody, reads levels as those methods read them, and leaves the admin-only add settings to the endpoints |
| `adminMode()` | The methods of `SecurityAdminUtils` and `AdminSecurityGroupUtils` | `userMode()` in admin mode |

The builders each keep one method's behavior:

| Builder | What it turns on |
|---|---|
| `notifying(adds, changes)` | Notifications for adds, changes, or both |
| `keepingModelLimits()` | A change on an engine whose grant does not give its usage limit keeps the limit of the person's, team's, app's or engine's grant |
| `keepingLevels()` | A change whose grant has a null or blank level keeps the level the person, team, app or engine has; one that gives no level, end date or usage limit is refused |
| `keepingEndDates()` | A change whose grant has a null end date keeps the end date the person, team, app or engine has, and a blank one removes it |
| `allowingSelfRemoval()` | Anyone can take away their own access to a project or an engine |
| `removingInsightPermissions()` | Taking someone off a project takes their insight permissions too |
| `withoutTeamExistsCheck()` | A team need not be registered to be given access |
| `keepingTeamType()` | A team's type is stored as given |
| `rejectingSameLevel()` | Giving a team the level it has is refused, unless the change gives an end date or a blank one that removes the team's |
| `grantedBy(id, type)` | Who the rows say gave the access, when it is not the user |
| `approving(target, requests)` | The target's own access requests are marked approved in the same transaction, and people who have access already keep their usage limit, and their end date unless the approval gives one |

`PermissionBatchUtils` reads them through the accessors, such as `isAdminMode()`
and `notifiesAdds()`.

## Usage limits on a model

A model's usage limits are kept in `MODELUSAGELIMIT` and `MODELUSAGELIMITRULE`
(`prerna.auth.utils.SecurityModelUsageLimitUtils`), apart from the permission
tables. The limits on grants, and a model's public use limit and total, are
part of permission batches: they are validated with the change and written in
the batch's own transaction through `SecurityModelUsageLimitUtils.setLimit`.

- A person's grant on a model is `ModelUsageLimitKey.direct(engineId,
  userId, userType)`, a team's is `ModelUsageLimitKey.team(engineId, teamId,
  teamType)`, an app's or engine's is `ModelUsageLimitKey.grantee(engineId,
  granteeEngineId, granteeEngineType)`, and
  the subjects `PUBLIC` and `MODEL` are
  `ModelUsageLimitKey.publicUse(engineId)` and `modelTotal(engineId)`.
- A person's grant keeps its limit with the grant's login type: the change's
  subject type, or else the one login type `SMSS_USER` has for the user id.
  Read a grant's limit with `SecurityModelUsageLimitUtils.findDirectLimit`,
  which matches the login type asked.
- Removing a login's grant removes the limit kept with its login type. A change
  that leaves the limit as it is writes nothing, unless `ExpiredAccessRemoval`
  removed the grant and its limit during the save: the limit is then written
  again with the grant.
- A key has one `MODELUSAGELIMIT` row: `setLimit` deletes every row the
  key has, its rules first, and writes one new row. Should two writes at the
  same time leave two, reads use the one changed last.
- Every write ends with `AccessChangeVersion.markChanged()`, called after its
  transaction commits, never inside it, so what is cached on the server is read
  again: the limits (`ModelUsageGuard`) and the access the engine proxy checks
  (`SecurityCachedAccessUtils`). That includes writes of grants, team
  memberships, whether an engine, project or insight is public, whether an
  engine or project is discoverable, an engine, project or insight added or
  deleted, and who is an admin. A new kind of write that decides who can use
  what calls it too.
  `setLimit` and the deletes run in the caller's transaction and leave it to
  the caller.
- No limit defined (null) and Unlimited are different: no limit defined passes
  the decision on to the next source, Unlimited ends it.

### How a grant's limit is read when it is saved

1. With `keepingModelLimits()`, a `CHANGE` whose grant does not give its
   usage limit (`isUsageLimitGiven()` is false and `usageLimit` is null) keeps
   the current limit. The engine user methods that take only a level and an end
   date, which the endpoints call when a form has no `usageLimit`, use it, and
   so do the bulk engine edit methods, whose rows without a `usageLimit` key
   keep the person's limit.
2. Otherwise the grant's `usageLimit`: the one a Java caller gave with
   `withUsageLimit`, null included, or the one read from JSON; null is no limit
   defined.

The limit is then normalized (`SecurityModelUsageLimitUtils.normalize`): 0
means no limit defined, so rules of 0 are dropped. In a batch read from JSON,
`"usageLimit": null` is the same as leaving it out: no limit defined, since
`usageLimitGiven` is not read from JSON. The bulk engine methods' rows give the
limit as a `usageLimit` key, a map or JSON text; a key with null gives no limit
defined, so on an edited row it removes the limit
(`PermissionBatchUtils.engineGrant`). Token amounts are longs end to end.

### Who may set a limit

Only a model's owners, and admin mode, set usage limits.

| Whose limit | Owners | Editors | Admin mode |
|---|---|---|---|
| A person's, at any level | Yes | No | Yes |
| Their own | Yes | No (they cannot change their own grant) | Yes |
| A team's limit, the public use limit, the total | Yes | No | Yes |

Editors still add people and change the level of Read-Only and Editor people,
as the level rules allow. An editor's add gives no limit, and an editor's
change keeps the current limit: it sends the limit back as it is, or, through
the engine user methods, sends no `usageLimit`. A change by an editor that
leaves any other limit is refused with "Only owners can set usage limits".
`PermissionAllowedChanges` holds this as `limitLevels` (every level for
owners, none for anyone else) and `canChangeModelLimits` (owners and admin
mode).

Only owners, and admin mode, take away the access of someone whose grant on the
model has a usage limit, rules or Unlimited, on any of their login types, or
give them an earlier end date. The limit goes with the grant, so otherwise an
editor could lift it: take the person away and add them back with no limit, or,
on a public model, just take them away and leave them on the public use limit.
This holds for someone leaving on their own too. Dropping an end date, or moving
it later, is open to editors, since the limit stays for as long or longer.

### What is refused

Each refusal is a reason on the change, following the no-leak rules:

- `INVALID_USAGE_LIMIT`: a limit on an engine that is not a model, or
  `SecurityModelUsageLimitUtils.findProblem` refuses the limit where it is set,
  such as a cost rule on a model without known prices
  (`ModelUsageCost.hasKnownPrices`), a shared rule on a person's grant, or a
  rule for each person on the total.
- `OWNERS_ONLY`: someone who is not an owner leaves a limit other than the
  current one on a person or a team ("Only owners can set usage limits"), or
  changes the public use limit or the total. The engine user methods throw it
  with that message.
- `ENDS_LIMITED_ACCESS`: someone who is not an owner takes away the access of a
  person with a usage limit on the model, their own included, or gives them an
  earlier end date ("Only owners can end or shorten the access of someone with
  a usage limit"). The engine user methods throw it with that message.
- `NOT_WELL_FORMED`: a `PUBLIC` or `MODEL` change that is not a `CHANGE` on an
  engine, or that carries a level or an end date.

### Audit trail

Every usage limit a save leaves different is recorded as a `USAGE_LIMIT_UPDATE`
event (`ModelUsageLimitAudit`), in the `USAGE_LIMIT` category: the limit before
and after as `{"usageLimit": ...}` (null for no limit defined), and
`details.limitType` (`DIRECT`, `TEAM`, `APP`, `ENGINE`, `PUBLIC` or `MODEL_TOTAL`,
with the team for a Team Limit and the grantee's id and catalog type for an App
Limit or an Engine Limit). A grant's removal records its limit removed with it
(`removedWithGrant`), and so does a grant that ended, removed by SEMOSS
(`ExpiredAccessRemoval`, `reason` `EXPIRED`). Changes to a model's public use
or total record only this event, since they change no access. `PermissionChangeValidation` keeps the limit
before the change (`getCurrentUsageLimit`) for it. A model's owners read its limit changes on its
Audit tab (`ResourceAuditReadService`); admins read them with the access changes, the app and engine
setting changes and the denied requests in Enterprise Usage & Activity (the `audit` source of
`EnterpriseUsageUtils`).

Each change to an app's or engine's own settings records an event of its own: renamed
(`PROJECT_RENAME`, `ENGINE_RENAME`), display name (`..._DISPLAY_NAME_UPDATE`), made public or private
(`..._GLOBAL_UPDATE`), discoverable (`..._DISCOVERABLE_UPDATE`), an app made a template
(`PROJECT_TEMPLATE_UPDATE`), an app marked as having its own login page
(`PROJECT_CUSTOM_LOGIN_UPDATE`, at `HIGH` severity, since its portal is then served to signed out
visitors) and metadata set or loaded (`..._METADATA_UPDATE`), from the owner's and
the admin's paths alike, with the setting and its new value in `details`.
`AuditEventType.SETTING_CHANGES` lists them; Enterprise Usage counts them as `SETTING_CHANGES`. Saving
an app's blocks (`PROJECT_BLOCKS_UPDATE`), replacing an app by upload (`PROJECT_REPLACE`) and a user
showing or hiding an engine in their own lists (`ENGINE_VISIBILITY_UPDATE`) have their own events too,
on the Audit tab only. No code records `PROJECT_UPDATE` or `ENGINE_UPDATE`; they are kept so stored
events of those types still read.

Exporting a project or an engine for download records `PROJECT_EXPORT` (`ExportProject`,
`ExportProjectApp`, `ExportApp`) or `ENGINE_EXPORT` (`ExportEngine`, `ExportDatabase`), both at `HIGH`
severity, since a copy of the resource leaves the platform. `UserAuditTrailUtils.recordProjectExport`
and `recordEngineExport` record it once the archive is built, with `details.reactor` (the pixel name,
from `AbstractReactor.getPixelName`), the project's `projectType`, and `keepGit` where the export can
keep the version history. An export that fails records its failure under the same event type
(`AUDITED_REACTORS`), never a success. Owners see both on the Audit tab with those three details.

An admin closing a user's room with an agent (`AdminCloseRoom`, from the admin Agent Runs page) records
`AGENT_ROOM_CLOSE` at `HIGH`: the room's user is the subject, the agent the target (`PROJECT`), the room
in the context, and `closedRoomIds` and `cancelledRunIds` in `details`. It is not on the agent's Audit
tab, which would show its owners another user's conversation. `AgentRunService.closeRoomForAdmin` checks
the caller is an admin and records the event itself, so no caller closes a room unchecked or unrecorded.

### Reads

- `getPermissions` gives each grant on an engine its `usageLimit`. On a model
  it adds `publicUse` (`isPublic`, `usageLimit`), `modelTotal` (`usageLimit`),
  `costLimitsAvailable`, `price` (`ModelUsageCost.priceEntry`), and
  `allowedPermissionChanges.limitLevels` and `canChangeModelLimits`.
- `getPermissionsToCopy` gives each grant on an engine its `usageLimit`, so a
  copy between models can keep it.
- `EffectivePermissionUtils.getEffectivePermissions` adds each person's `usage`
  on a model (`billedTo`, `unlimited`, `rules`, `nextTeams`, `notApplied`), from
  one `ModelUsageLimitResolver.resolveStored` for everyone, with `publicUse`,
  `ceilings` and each `unlistedTeams` row's `usageLimit`.
- `SecurityAccessPermissionBatchUtils.getUsageLimitPath` (the model's editors
  and owners, or admin mode) and `getMyUsageLimitPath` (anyone who can use the
  model) return how limits apply to one person, and `getMyUsageLimitPaths` how
  they apply to the signed in user on every model they can use. Someone who may
  not see the model gets the same answer as for a model that does not exist.
- `getUsageLimitPath` needs the person's login type, normalized as other login
  types are (`SecurityGroupManagerUtils.normalizeUserType`), in admin mode too.
  Outside admin mode the person must have a grant on the model as stored: their
  own, or a team's they are in; the model being public is not enough. It hides
  what is not on this model (`ModelUsagePathView.toMap(path, true, true)`): the
  `ALL_MODELS` and `PLATFORM` steps have no `rules` and say
  `"rulesHidden": true`, and `TEAM` steps have no `teamTotal`. The person's own
  paths and admin mode show everything (`ModelUsagePathView.toMap(path,
  true)`).

## Errors

A permission method builds its `PermissionErrorRules` from the messages it has
always thrown:

```java
new PermissionErrorRules(endDate)
        .illegalAccess(PermissionProblem.ErrorCode.NO_PERMISSION, INSUFFICIENT_PRIVILEGES)
        .illegalArgument(PermissionProblem.ErrorCode.ALREADY_HAS_ACCESS, "This user already has access ...")
        .illegalArgumentWithIds(PermissionProblem.ErrorCode.NO_ACCESS, "... the following users ...: ")
```

- `illegalAccess(code, text)` and `illegalArgument(code, text)` give one text.
- `illegalArgument(code, () -> text)` builds a text that reads the current
  rows only when the problem is found.
- `illegalArgumentWithIds(code, text)` lists every id with the problem after
  the text, for a bulk method.
- `PermissionErrorRules.forApprovals(endDate)` holds the texts every access
  request approval shares.

The rules are checked in the order they are added, and the first one that any
problem matches is used. Problems no rule matches get the messages every
method shares: only admins can give access, someone does not exist, someone is
listed twice, an end date cannot be read (naming the end date given to the
constructor), has passed, or is given to an Author. Anything else gets the
batch's own `PermissionBatchException`.

## Invariants

- Keep the batch classes plain data: a no-argument constructor and fields Gson
  can read. Add fields; do not rename or remove them, since semoss-ui and the
  Monolith endpoints send and read them as they are. `PermissionErrorRules` is
  built in Java only and never read from JSON.
- Keep `PermissionBatchOptions`, `PermissionAllowedChanges`,
  `PermissionBatchValidation` and `PermissionChangeValidation` package-private
  in `prerna.auth.utils`, next to `PermissionBatchUtils`. Anything that decides
  admin mode, or holds what validating found, must not be reachable from
  outside that package.
- Put no database access, permission checks or Semoss utilities here, and do not
  depend on `prerna.auth.utils`. Rules belong in `PermissionBatchUtils`.
- Keep `PermissionBatchUtils` package-private, and its save methods with it. A
  new public way to change access is a method on one of the public classes above
  that calls it.
- Admin mode comes only from holding `SecurityAdminUtils` or
  `AdminSecurityGroupUtils` from `getInstance(user)`. Never take
  `PermissionBatchOptions`, or an admin flag, from a public method's callers.
- Never write the permission tables above directly. A new way to change access
  builds a `PermissionBatch` and saves it through `PermissionBatchUtils`.
- Someone without permission on a target learns nothing from asking. Check
  who may see or change a target before anything that reads it or the people in
  the batch, and give them the same answer whether the target is missing, is not
  theirs, or is the wrong type (such as a login provider group asked about as a
  custom team). Only admin mode, and those who may see the target, are told
  why it cannot be changed. A refused change never says anything about its
  person: whether they exist, have access, or are a member.
- A new option is a private field with its doc comment, a builder that turns it
  on, an accessor, and the check or write in `PermissionBatchUtils` that reads it.
- A new target resource type needs, together: the `TargetResourceType` value, a
  `PermissionTargetResource` factory, `describe()`, the permissions, checks,
  reads and writes in `PermissionBatchUtils`, and the type in
  `libs/sdk/src/api/access.ts`.
- A new subject category needs, together: the `SubjectCategory` value, a
  `PermissionSubject` factory, `describe()`, its own read, validation and write
  in `PermissionBatchUtils` (`readGranteeChangeFields`, `validateGranteeChange`
  and `writeGranteeGrant` are the ones for `GRANTEE`), its key in `subjectKey`,
  its branch in `blockForNoPermission` and in `PermissionBatchAudit`, and the
  category in `libs/sdk/src/api/access.ts`.
- A new problem code needs a doc comment on the `Code` value and a check in
  `PermissionBatchUtils` that sets it. Methods that need their own message for
  it add a rule to their `PermissionErrorRules`.
- Name things for what they do, and write docs and comments in ASCII that
  describe the current behavior.

## Verification

Tests live in `test/prerna/auth/utils`:

- `PermissionBatchUtilsUnitTests`: Bulk Access Management's validation, saves,
  reads and admin mode, through `SecurityAccessPermissionBatchUtils`.
- `PermissionBatchUtilsSaveChangesUnitTests`: the options and rules the single
  and bulk permission methods share.
- `AbstractAccessEditUnitTestsSetup`: every method that gives or edits the access
  of a person, a team, an app or an engine, for four test classes that run them
  all against the same table of levels and end dates. A new method that gives or
  edits access belongs in its lists.
  - `AccessEditUnitTests`: what an edit changes and keeps, also when another save
    runs during it.
  - `AccessEndDateRulesUnitTests`: end dates that have passed, and Authors, whose
    access never ends.
  - `EndedAccessUnitTests`: access that has ended, giving it again, removing it,
    and what happens when `ExpiredAccessRemoval` runs during a save.
  - `AccessEditUsageLimitUnitTests`: the usage limit on access to a model.
- `StoredAccessUnitTests`: when a stored row counts as access.
- `PermissionBatchUtilsUsageLimitUnitTests`: usage limits on a model's grants,
  its public use and its total: how they are read, who may set them, what is
  refused, the engine user methods and project propagation, and the reads.
- `SecurityModelUsageLimitUtilsUnitTests`: how limits are stored, one row for
  each key, and which one applies, on the security database's own tables.
- `EffectivePermissionUtilsUnitTests`: the effective access view.
- `EngineDelegatedPermissionUnitTests`: an app's, agent's or engine's permission
  on an engine or project: who gives it, what it can be, how it is saved, read,
  listed on the Resource Delegated Access pages and cleaned up.
- `SecurityCachedAccessUtilsUnitTests`: what the engine proxy's check reads.

`test/prerna/auth/access/ModelUsagePathViewUnitTests` covers the path view, in
full and with the limits on other models hidden.
