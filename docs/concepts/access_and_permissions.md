# Access and Permissions

This page explains, from the start, how SEMOSS decides who can use what. Read it first if you are new to the platform or to this part of the code. The full rules, with the test that guards each one, are in [engine access](../platform_services/engine_access.md).

Every access decision answers one question:

> Does whoever is making this call hold the level this call needs, on the thing it is calling?

The sections below take that question apart: the thing being called, the levels, who can be making the call, and how the answer stays up to date.

## The pieces

**The thing being called** is an engine or a project. An engine is a database, a model, a vector database, a storage, a function or a guardrail. A project is an app, an agent or a skill. This page calls it the **target**.

**A level** says how much someone can do with a target. There are three ([AccessPermissionEnum](../../src/prerna/auth/AccessPermissionEnum.java)), and each includes the ones below it:

| Level | On the screens | Stored as | What it allows |
| --- | --- | --- | --- |
| `OWNER` | Author | 1 | Everything: settings and secrets, deleting it, and deciding which apps, agents, engines and teams can use it |
| `EDIT` | Editor | 2 | Changing its contents, and giving people access |
| `READ_ONLY` | Read-Only | 3 | Using it: running a query, asking a model, opening an app |

A lower number is a higher level.

**A grant** is a stored row that says who holds which level on which target, and until when. A grant with no end date lasts until someone removes it.

**A person** is a user id and a login type together, since the same id under two login types is two people.

## How a person gets access

A person can have access to a target in three ways:

1. **Their own grant.** Someone gave it to them by name.
2. **A team's grant.** Someone gave it to a team they are in: a custom team, or a group from their login provider.
3. **The target is public.** Everyone has `READ_ONLY` on it.

The highest level counts. Take a database called Orders DB:

| Grant on Orders DB | Level |
| --- | --- |
| Dana | `READ_ONLY` |
| The Sales team, which Dana is in | `EDIT` |

Dana can edit Orders DB, because the team's level is the higher one. If Dana leaves the Sales team, Dana can still read it, on their own grant.

## When an app needs access that its users do not have

Now take an app, Order Form. Its users fill in a form, and the app's own code saves a row in Orders DB. Dana should be able to submit an order, and has no reason to open the whole database.

One way would be to give every user of the form `EDIT` on Orders DB. That gives them far more than the form does: they could change any row, from anywhere on the platform.

So the owner of Orders DB gives the access to **the app** instead:

> Orders DB gives Order Form `EDIT`.

Order Form's code can then write to Orders DB, whoever is using the form. Two words name the two sides of this:

| Word | What it names | Here |
| --- | --- | --- |
| **Grantee** | Who receives the permission | Order Form |
| **Delegated permission** | What it receives: a level on the target | `EDIT` on Orders DB |

If you know databases, it is the same idea as a view or a stored procedure that runs with its owner's rights: people use the procedure, and the procedure uses the table.

A grantee is one of three things, and each uses its permission in its own way:

| Grantee | Who uses the permission | Example |
| --- | --- | --- |
| An app | The app's custom reactors | A form that saves a row in a database |
| An agent | The agent's runs | An agent that loads a skill, or asks a model, that its users cannot open |
| An engine | The engine's own code | A vector database that embeds documents with a model |

An app and an agent are both projects, so as a grantee each has the type `PROJECT`. An engine has its catalog type, such as `VECTOR`. An engine can give a permission to all three. A project gives one to apps and agents.

### What a delegated permission covers

- **It belongs to the grantee, not to its users.** Dana can submit the form. When Dana opens Orders DB directly, the check looks at Dana's own access, and refuses.
- **It is for one grantee on one target.** Another app gets nothing from it, and Order Form gets nothing on another database.
- **It is `READ_ONLY` or `EDIT`, never `OWNER`.** The target's settings and secrets stay with its owners.
- **It adds to what a person has, and takes nothing away.** Someone with their own access to Orders DB keeps it, inside the form and outside it.
- **It can end.** Like any grant, it can have an end date. On a model it can also carry a [usage limit](../model_usage_limits/README.md).

An app needs no delegated permission on itself. Its own code always has `EDIT` on the app's own project, whoever is using it, because the code works with the project's own data and Python process, and most people who use an app can only view it. It is not `OWNER`, so the project's settings and secrets stay with its owners.

Before you give one, ask two things: what does the grantee's code do with the target, and who can open the grantee? Everyone who can use the app can do, through it, what its code does.

### Giving one

An owner of the target gives it, in one of two places:

- the **Access Control** tab of the engine or project, or
- the **Resource Delegated Access** page in Settings, which lists the ones on everything you can edit. In admin mode, **All Resource Delegated Access** lists every one.

The same change is a call to Monolith:

```
POST /Monolith/api/auth/engine/setEngineDelegatedPermission
engineId=<Orders DB id>&granteeEngineId=<Order Form id>&granteeEngineType=PROJECT&permission=EDIT
```

Each one is a row in the `ENGINE2ENGINEPERMISSION` table of the security database. [Giving an app, an agent or an engine a permission](../platform_services/engine_access.md#giving-an-app-an-agent-or-an-engine-a-permission) has every endpoint and field.

## Following one call

Dana, who has no access of their own to Orders DB, submits the form. The app's custom reactor runs:

```java
IRDBMSEngine database = (IRDBMSEngine) Utility.getDatabase(databaseId);
try (Connection connection = database.getConnection()) {
	// insert the order
}
```

1. **`Utility.getDatabase` returns a proxy**, an object that stands in front of the real database and has the same methods. Nothing is refused yet.
2. **The reactor calls `getConnection()` on the proxy.** Before passing the call on, the proxy asks `EngineAccessGuard.check` ([EngineAccessGuard](../../src/prerna/engine/impl/pipeline/EngineAccessGuard.java)).
3. **The guard reads the level the method needs** from its [@EngineAccess](../../src/prerna/engine/api/EngineAccess.java) annotation. Custom code needs `EDIT` for `getConnection`, since a connection can write.
4. **The guard asks for Dana's level** with `SecurityCachedAccessUtils.getUserAccess`. Dana has none, so it goes on.
5. **The guard works out who is making the call** by reading the call stack, the list of methods running now. It finds a class of Order Form.
6. **The guard asks what Orders DB gives Order Form** with `SecurityCachedAccessUtils.getDelegatedPermission`. The answer is `EDIT`, which covers the level needed.
7. **The call goes through**, and its row on the Activity Log says why: `DELEGATED`, with Order Form as the grantee.

```mermaid
flowchart TD
    A["A method is called on an engine or project"] --> B["Read the level the method needs"]
    B --> C{"Does the signed in person hold it?"}
    C -- Yes --> OK["The call goes through"]
    C -- No --> D{"Did the target give it to the app, agent or engine making the call?"}
    D -- Yes --> OK
    D -- No --> F{"Is an app's custom reactor making the call?"}
    F -- Yes --> NO["The call is refused"]
    F -- No --> E{"Is it one of the platform's own cases, such as admin mode?"}
    E -- Yes --> OK
    E -- No --> NO
```

The platform's own cases are for the platform's code, never for an app's. An admin who runs an app has only their own grants in the app's custom reactors, even in admin mode.

The check runs on every method call. An app or an engine never says who it is: the guard works that out from the running code, so an app cannot claim to be another app. An agent's run is declared by the platform code that runs the agent, after it checks that the person may use that agent.

### A chain of calls

One call often leads to another. Suppose Order Form asks a model, and the model runs a guardrail on every question. Each link is checked on its own:

| Call | Goes through when |
| --- | --- |
| Order Form asks the model | the person has access to the model, or the model gives it to Order Form |
| The model runs the guardrail | the person has access to the guardrail, or the guardrail gives it to the model or to Order Form |

Access to the first link says nothing about the second. When an app works for you and fails for someone else, look for the link that only you have access to.

## When a change takes effect

The check runs on every call, so [SecurityCachedAccessUtils](../../src/prerna/auth/utils/SecurityCachedAccessUtils.java) keeps its answers in memory for up to 30 seconds instead of reading the security database each time. The platform's own checks of whether a user can view, edit or owns something, such as `SecurityProjectUtils.userCanEditProject`, use the same answers. Someone whose access is removed must not go on using the old answer, so the platform keeps a version number, [AccessChangeVersion](../../src/prerna/auth/utils/AccessChangeVersion.java):

- `AccessChangeVersion.markChanged()` adds one to it. Every write that changes who can use what calls it.
- `AccessChangeVersion.current()` reads it. The kept answers remember the version they were read under, and are thrown away when it is a different one.

For example, an owner makes a public app private:

| Step | What happens | Version |
| --- | --- | --- |
| 1 | Dana opens the app. The database says it is public, and the answer `READ_ONLY` is kept | 7 |
| 2 | The owner makes the app private. `SecurityProjectUtils.setProjectGlobal` saves it, then calls `markChanged()` | 8 |
| 3 | Dana's next call finds answers kept under 7 while the version is 8. They are thrown away, the database is read again, and the call is refused | 8 |

The number belongs to one server. On a cluster, the other servers take up the change when the answers they keep reach 30 seconds. A grant that reaches its end date stops counting in the same way, within 30 seconds.

### If you write code that changes access

Permission changes are saved through `PermissionBatchUtils`, which calls `markChanged()` for you. Any other write calls it itself when it changes one of the things below. Only classes in `prerna.auth.utils` can call it, so the write belongs in that package too:

- who has a grant, or who is in a team
- a delegated permission
- whether an engine, project or insight is public, or an engine or project is discoverable
- an engine, project or insight being added or deleted
- who is an admin
- a model's usage limit

Two rules go with it:

- **Call it after the write is committed, never inside the transaction.** If the version moved first, another call could read the old row, keep it under the new version, and go on using it.
- **Test it without calling `markChanged()` in the test.** Read the answer, make the change through your method, and read the answer again. If the test calls `markChanged()` itself, it passes even when your method forgets to. [SecurityCachedAccessUtilsUnitTests](../../test/prerna/auth/utils/SecurityCachedAccessUtilsUnitTests.java) has examples.

## Reading a refusal

A refusal says which target, which level, and who was asking. It reads the same whether the target is missing or not yours, so it never reveals that something exists.

| The message says | Who made the call | What gives it access |
| --- | --- | --- |
| `Engine <id> does not exist or user does not have READ_ONLY permission on it` | The platform, for the person | Give the person, or a team they are in, that level |
| `... neither the user nor the app has EDIT permission on it, which a custom reactor needs to call getConnection` | An app's custom reactor | Have the engine give the app a delegated permission, or give the person that level |
| `... neither the user nor engine <id> has READ_ONLY permission on it` | Another engine's own code | Have the engine give the calling engine a delegated permission |
| `... neither the user nor agent <id>, whose run made the call, has READ_ONLY permission on it` | An agent's run | Have the engine or project give the agent a delegated permission |

The Activity Log answers the opposite question, why a call was allowed. Every engine and project call it lists carries a reason: `DIRECT` (their own grant), `TEAM`, `PUBLIC`, `DELEGATED` and [a few more](../platform_services/engine_access.md#why-a-call-went-through-on-the-activity-log).

## Which one do I want?

| You want | Do this |
| --- | --- |
| One person to use an engine or project | Give them a grant |
| A group of people to use it, including people who join later | Give a team a grant |
| Everyone to use it | Make it public |
| People to find it and ask for access | Make it discoverable |
| An app's reactors to use it for people who have no access to it | Give the app a delegated permission |
| An agent to load a skill, or ask a model, that its users cannot open | Give the agent a delegated permission |
| A vector database to embed with a model for anyone who uses the vector database | Give the vector database a delegated permission on the model |

## Words that are easy to mix up

| Words | The difference |
| --- | --- |
| Grantee, delegated permission | The grantee is who receives the access. The delegated permission is the access it receives |
| Public, discoverable | Everyone can use a public target. Everyone can find a discoverable one and see its details, and asks for access to use it |
| Dependency, delegated permission | An app's dependencies list what it uses. A delegated permission is what lets its code use it for people with no access of their own |
| Admin, owner | An owner holds the top level on one target. An admin manages every target in admin mode, and outside admin mode has only their own grants, like anyone else |
| Delegated permission, delegating a question, delegated token | Only the first is about access to engines and projects. A chat can delegate a question to a person, and a Microsoft sign in has a delegated token. Write "delegated permission" in full, so the reader knows which one you mean |

## Where to go next

- [Engine access](../platform_services/engine_access.md): the level each method needs, every rule of the check and the test that guards it.
- [Authentication and authorization](../platform_services/authentication_and_authorization.md): accounts, sign in, sessions, and what each write method needs.
- [The permission batch model](../../src/prerna/auth/access/AGENTS.md): how a permission change is described, checked and saved, for changing that code.
- [Using engines in a custom reactor](../how-to-guides/writing_custom_reactors.md#using-engines): what a reactor's calls need, with code.
- [Model usage limits](../model_usage_limits/README.md): how much a person, a team or an app can use a model.
