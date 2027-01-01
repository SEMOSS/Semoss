/*******************************************************************************
 * Copyright 2015 Defense Health Agency (DHA)
 *
 * If your use of this software does not include any GPLv2 components:
 * 	Licensed under the Apache License, Version 2.0 (the "License");
 * 	you may not use this file except in compliance with the License.
 * 	You may obtain a copy of the License at
 *
 * 	  http://www.apache.org/licenses/LICENSE-2.0
 *
 * 	Unless required by applicable law or agreed to in writing, software
 * 	distributed under the License is distributed on an "AS IS" BASIS,
 * 	WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * 	See the License for the specific language governing permissions and
 * 	limitations under the License.
 * ----------------------------------------------------------------------------
 * If your use of this software includes any GPLv2 components:
 * 	This program is free software; you can redistribute it and/or
 * 	modify it under the terms of the GNU General Public License
 * 	as published by the Free Software Foundation; either version 2
 * 	of the License, or (at your option) any later version.
 *
 * 	This program is distributed in the hope that it will be useful,
 * 	but WITHOUT ANY WARRANTY; without even the implied warranty of
 * 	MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * 	GNU General Public License for more details.
 *******************************************************************************/
package prerna.engine.impl.pipeline;

import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import prerna.auth.AccessPermissionEnum;
import prerna.auth.User;
import prerna.auth.access.EngineGrantee;
import prerna.auth.access.UserAccess;
import prerna.auth.utils.SecurityCachedAccessUtils;
import prerna.engine.api.EngineAccess;
import prerna.engine.api.IEngine;
import prerna.engine.impl.model.Room;
import prerna.om.Insight;
import prerna.om.InsightStore;
import prerna.om.ThreadStore;
import prerna.reactor.IReactor;
import prerna.reactor.interceptor.IInputReactor;
import prerna.reactor.interceptor.IOutputReactor;
import prerna.util.InternalUtility;
import prerna.util.SandboxedClassLoading;
import prerna.util.Utility;

/**
 * Checks that a call to an engine or project method is allowed before the
 * engine proxy passes it on. Every method of the engine and project interfaces
 * carries an {@link EngineAccess} level. Nothing turns the check off.
 *
 * <p>
 * <b>Who is acting</b> is read from the call stack, from the proxy down:
 * <ul>
 * <li><b>A project's custom code</b>, when one of its classes comes first. The
 * classes of the JDK and of shared libraries are passed over, so a call a
 * project makes through a lambda, a stream or a library is still the
 * project's.</li>
 * <li><b>An engine</b>, when an engine's own class or another proxy call comes
 * first: a vector database calling the model that makes its embeddings, or a
 * function engine opening its storage engine. The engine is the one answering
 * the proxy call that runs on the thread, or the one being opened
 * ({@link RunningEngineCall}), so the calls an engine makes from its
 * {@code open} are its own. A reactor a user runs inside an engine's call, such
 * as a tool of a project, is the platform again. An engine object a project's
 * custom code creates or extends and calls itself, with no proxy in between,
 * acts as that project's custom code.</li>
 * <li><b>The platform loading</b> an engine or project, when the getter that
 * loads it comes first.</li>
 * <li><b>The platform</b> otherwise.</li>
 * </ul>
 *
 * <p>
 * <b>A project's custom code</b> needs the method's level, and the level given
 * for project code when it makes the call itself. It has the level when the
 * user signed in on the thread holds it, or when the engine or project called
 * gave the project a permission that covers it. On its own project it has EDIT.
 * It runs only for the user signed in on the thread, never for the user of an
 * insight or room it passes, and with no signed in user it is refused. Being an
 * admin gives it nothing.
 *
 * <p>
 * <b>An engine</b> calling another engine needs the method's level for the
 * signed in user, or a permission the other engine gives it that covers the
 * level ({@code ENGINE2ENGINEPERMISSION}). When an app's custom code made the
 * call the engine answers, directly or through other engines' calls, a
 * permission the other engine gives that app counts too, when it covers the
 * level the app's own code needs for the method, so an engine between them
 * never gives the app more than calling the other engine itself would. A
 * reactor the user runs, or the platform loading an engine, between the app's
 * code and the engine leaves the app out. Without one, it goes through only
 * when it calls itself, when the engine answering is a project, when the other
 * engine is a venv engine, when the method needs READ_ONLY and the other engine
 * is public, or as a platform call does below, except for reading a
 * discoverable engine. An engine calling a project is checked as the platform
 * is.
 *
 * <p>
 * <b>An agent's run</b> ({@link AgentRunOperation}) is the platform's Java code
 * on the run's thread. A call it makes that the person's own access does not
 * cover goes through when the engine or project called gave the agent a
 * permission that covers it, and an engine's call inside the run counts the
 * agent as the app behind the call. Python, other threads and a project's
 * custom code never act as the agent.
 *
 * <p>
 * <b>The platform</b> needs the method's level for the signed in user. The call
 * also goes through when:
 * <ul>
 * <li>the platform is loading;</li>
 * <li>the proxy was handed out for the platform's own use
 * ({@link InternalUtility#getPlatformModel(String)});</li>
 * <li>the platform is running a {@link PlatformOperation}, its own work for no
 * user, such as a cluster sync;</li>
 * <li>the method needs READ_ONLY and the platform may read the engine or
 * project for the user: a discoverable one, or a project with an insight the
 * user can open;</li>
 * <li>the user is an admin and an {@link AdminOperation} is running: an admin
 * reactor or endpoint is acting;</li>
 * <li>the security database has no engine or project with the id, which is so
 * only while it is created or deleted.</li>
 * </ul>
 * A call the platform makes with no signed in user, outside a platform
 * operation, is refused.
 */
public final class EngineAccessGuard {

	private static final Logger classLogger = LogManager.getLogger(EngineAccessGuard.class);

	private static final String PLATFORM_PACKAGE = "prerna.";
	private static final String CLOSE = "close";

	/**
	 * The methods of {@link Utility} and {@link InternalUtility} that load an
	 * engine or project. A proxy call made while one of them runs is the platform
	 * loading, whoever asked for the engine, except a call the engine being opened
	 * makes from its {@code open}, which is that engine's.
	 */
	private static final Set<String> LOADERS = Set.of("getProject", "getEngine", "getDatabase", "getStorage",
			"getModel", "getVectorDatabase", "getReactorEngine", "getFunctionEngine", "getGuardrailEngine",
			"getVenvEngine", "loadProject", "loadEngine", "baseGetEngine");

	private static final StackWalker STACK = StackWalker
			.getInstance(Set.of(StackWalker.Option.RETAIN_CLASS_REFERENCE, StackWalker.Option.SHOW_HIDDEN_FRAMES));

	private static final RequiredLevels READ_ONLY_LEVELS = new RequiredLevels(AccessPermissionEnum.READ_ONLY,
			AccessPermissionEnum.READ_ONLY);
	private static final RequiredLevels OWNER_LEVELS = new RequiredLevels(AccessPermissionEnum.OWNER,
			AccessPermissionEnum.OWNER);
	private static final RequiredLevels CLOSE_LEVELS = new RequiredLevels(AccessPermissionEnum.READ_ONLY,
			AccessPermissionEnum.OWNER);

	private static final Map<Method, RequiredLevels> REQUIRED_LEVELS = new ConcurrentHashMap<>();

	private EngineAccessGuard() {
	}

	/**
	 * Refuses a call the caller has no permission for, and says why a call it lets
	 * through may be made.
	 *
	 * @param engineId       the id of the engine or project the proxy stands for
	 * @param catalogType    its catalog type, {@code PROJECT} for a project
	 * @param forPlatformUse true when the proxy was handed out for the platform's
	 *                       own use
	 * @param method         the interface method being called
	 * @param args           the call's arguments, or null
	 * @return why the call may be made, and the app, agent or engine making it when
	 *         the engine or project gives that one a permission
	 * @throws EngineAccessRefusedException if the call is not allowed
	 */
	static EngineAccessDecision check(String engineId, IEngine.CATALOG_TYPE catalogType, boolean forPlatformUse,
			Method method, Object[] args) {
		boolean targetIsProject = catalogType == IEngine.CATALOG_TYPE.PROJECT;
		// Methods of Object, such as toString, are not checked, and neither is a JVM
		// without the security database: the Java worker's engines send each call back
		// to the server, which checks it there
		if (method.getDeclaringClass() == Object.class || !SecurityCachedAccessUtils.isSecurityDatabaseLoaded()) {
			return EngineAccessDecision.UNCHECKED;
		}
		// The two levels the method needs, read from its @EngineAccess by
		// requiredLevelsOf and kept per method: one for every call, and one, the same
		// or higher, for a call an app's custom code makes itself
		RequiredLevels levels = REQUIRED_LEVELS.computeIfAbsent(method, EngineAccessGuard::requiredLevelsOf);

		// The signed in user's own access. getUserAccess gives the highest of their own
		// permission, their teams' permissions and public access, with which of those
		// it came from, or null for none
		User user = ThreadStore.getUser();
		UserAccess access = user == null ? null
				: SecurityCachedAccessUtils.getUserAccess(user, engineId, targetIsProject);
		AccessPermissionEnum held = access == null ? null : access.level();
		// The user holds the higher of the method's two levels, so the call goes
		// through whoever makes it. granteeMakingTheCall names the app, agent or engine
		// making it, so a model can count the call against its App Limit or Engine
		// Limit; it decides nothing about access
		if (covers(held, levels.forProjectCode())) {
			return EngineAccessDecision.person(access, targetIsProject ? null : granteeMakingTheCall(engineId));
		}

		AccessPermissionEnum required = levels.forEveryCall();
		// A project's custom code calling the method itself needs the level
		// for project code, which is higher on the methods that hand back a
		// connection or the engine's settings. directCallerIsProjectCode
		// looks only at the first class below the proxy
		if (levels.forProjectCode() != levels.forEveryCall() && directCallerIsProjectCode()) {
			required = levels.forProjectCode();
		}
		// The user holds the level this call needs
		if (covers(held, required)) {
			return EngineAccessDecision.person(access, targetIsProject ? null : granteeMakingTheCall(engineId));
		}

		// The user's own access is not enough, so who is making the call decides.
		// fromStack reads the call stack from the proxy down and answers one of four:
		// an app's custom code, an engine's own code, the platform loading an engine or
		// project, or the platform
		Caller caller = Caller.fromStack();
		// An app's custom code is acting. The only thing left that can cover the call
		// is the app's own permission, and every path in this block returns or throws,
		// so none of the platform's cases below ever apply to an app's code
		if (caller.kind() == CallerKind.PROJECT_CODE) {
			// Custom code runs only for the user signed in on the thread
			if (user == null) {
				throw refused(engineId, targetIsProject, method, required, null, caller);
			}
			// appPermission gives EDIT when the app is calling its own project, and
			// otherwise the permission the engine or project gives the app
			AccessPermissionEnum appLevel = appPermission(caller.projectId(), engineId, targetIsProject);
			if (covers(appLevel, required)) {
				// Only the reason recorded on the Activity Log differs: the app's own project,
				// or the permission the app was given
				if (targetIsProject && engineId.equals(caller.projectId())) {
					return EngineAccessDecision.of(EngineAccessReason.OWN_PROJECT, "appId", caller.projectId());
				}
				EngineGrantee app = EngineGrantee.ofProject(caller.projectId());
				return EngineAccessDecision.delegated(appLevel, app, EngineAccessDecision.VIA_APP_CODE, null,
						targetIsProject ? null : app);
			}
			// Neither the user nor the app may make the call
			throw refused(engineId, targetIsProject, method, required, user, caller);
		}
		// From here on the call is an engine's or the platform's. The platform loading
		// an engine or project goes through
		if (caller.kind() == CallerKind.ENGINE_LOADER) {
			return EngineAccessDecision.of(EngineAccessReason.PLATFORM, "rule", "LOADING");
		}
		// So does a proxy handed out for the platform's own use,
		// such as the one InternalUtility.getPlatformModel gives
		if (forPlatformUse) {
			return EngineAccessDecision.of(EngineAccessReason.PLATFORM, "rule", "PLATFORM_USE");
		}
		// So does the platform's own work for no user, such as a cluster sync.
		// PlatformOperation.covering names the platform operation running on this
		// thread, or gives null when none is or when a project's custom code is on the
		// stack
		String operation = PlatformOperation.covering();
		if (operation != null) {
			return new EngineAccessDecision(EngineAccessReason.PLATFORM, null,
					Map.of("rule", "PLATFORM_OPERATION", "operation", operation));
		}
		// The agent whose run the platform is doing on this thread, or null when there
		// is none or when a project's custom code is on the stack
		String agentId = AgentRunOperation.runningAgent();
		// An engine calling a project is checked as the platform is, so only an engine
		// calling another engine takes the block below
		boolean engineIsCalling = caller.kind() == CallerKind.ENGINE && !targetIsProject;
		if (engineIsCalling) {
			EngineGrantee calling = caller.engine();
			// First, the calling engine: getDelegatedPermission reads the permission the
			// engine called gives it
			AccessPermissionEnum engineLevel = calling == null || calling.isProject() ? null
					: SecurityCachedAccessUtils.getDelegatedPermission(calling, engineId, false);
			if (covers(engineLevel, required)) {
				return EngineAccessDecision.delegated(engineLevel, calling, EngineAccessDecision.VIA_ENGINE_CODE,
						calling, calling);
			}
			// Next, the app whose custom code made the call the calling engine is
			// answering. Its permission must cover the level the app's own code would need,
			// so going through an engine never gives the app more than calling directly
			AccessPermissionEnum originLevel = appPermission(caller.originAppId(), engineId, false);
			if (covers(originLevel, levels.forProjectCode())) {
				EngineGrantee app = EngineGrantee.ofProject(caller.originAppId());
				return EngineAccessDecision.delegated(originLevel, app, EngineAccessDecision.VIA_APP_CODE, calling,
						app);
			}
			// Then, the agent whose run is going on this thread, through the permission the
			// engine called gives the agent
			AccessPermissionEnum agentLevel = agentPermission(agentId, engineId, false);
			if (covers(agentLevel, required)) {
				EngineGrantee agent = EngineGrantee.ofProject(agentId);
				return EngineAccessDecision.delegated(agentLevel, agent, EngineAccessDecision.VIA_AGENT_RUN, calling,
						agent);
			}
			// Last, the cases that need no permission: the engine calls itself, the engine
			// answering is a project, the engine called is a venv engine, or the method
			// only reads a public engine. When none holds, the checks below still apply
			EngineAccessDecision allowedWithoutPermission = allowedWithoutPermission(calling, engineId, catalogType,
					required);
			if (allowedWithoutPermission != null) {
				return allowedWithoutPermission;
			}
		}
		// A pooled thread has no signed in user, and names its user through the insight
		// or room of the call, which userFromInsight reads. That is trusted only when
		// no project's custom code is anywhere on the stack, since the code could pass
		// someone else's insight
		if (user == null && !PlatformOperation.projectCodeIsOnTheStack()) {
			user = userFromInsight(args);
			access = user == null ? null : SecurityCachedAccessUtils.getUserAccess(user, engineId, targetIsProject);
			// The user of the call holds the level this call needs
			if (access != null && covers(access.level(), required)) {
				return EngineAccessDecision.person(access, null);
			}
		}
		// Still no user: the platform made the call
		// for no one, outside a platform operation
		if (user == null) {
			throw refused(engineId, targetIsProject, method, required, null, caller);
		}
		// The platform is doing an agent's run, and the engine or project gives the
		// agent a permission that covers the call; on a model the agent's App Limit
		// then counts it. An engine's call was already checked for the agent above
		AccessPermissionEnum agentLevel = engineIsCalling ? null : agentPermission(agentId, engineId, targetIsProject);
		if (covers(agentLevel, required)) {
			EngineGrantee agent = EngineGrantee.ofProject(agentId);
			return EngineAccessDecision.delegated(agentLevel, agent, EngineAccessDecision.VIA_AGENT_RUN, null,
					targetIsProject ? null : agent);
		}
		// The platform may read for the user an engine or project
		// that is discoverable, or a project with an insight the
		// user can open, which isReadableThroughPlatform answers.
		// An engine's call to another engine gets neither
		if (!engineIsCalling && required == AccessPermissionEnum.READ_ONLY
				&& SecurityCachedAccessUtils.isReadableThroughPlatform(user, engineId, targetIsProject)) {
			// The reason recorded says which of the two it was
			return EngineAccessDecision.of(targetIsProject && !SecurityCachedAccessUtils.isDiscoverable(engineId, true)
					? EngineAccessReason.INSIGHT
					: EngineAccessReason.DISCOVERABLE, null, null);
		}
		// The security database does not have the id, which is so only while the engine
		// or project is being created or deleted
		if (!SecurityCachedAccessUtils.idExists(engineId, targetIsProject)) {
			return EngineAccessDecision.of(EngineAccessReason.PLATFORM, "rule", "BEING_CREATED_OR_DELETED");
		}
		// An admin passes only while AdminOperation.isRunning,
		// that is, while an admin reactor or admin endpoint is
		// on the call stack and no project's custom code is
		if (SecurityCachedAccessUtils.isAdmin(user) && AdminOperation.isRunning()) {
			return EngineAccessDecision.of(EngineAccessReason.ADMIN, null, null);
		}
		// Nothing lets the call through
		throw refused(engineId, targetIsProject, method, required, user, caller);
	}

	/**
	 * Refuses work on a project that the caller has no permission for. It is for
	 * platform code that does the work without calling a method of the project,
	 * which {@link #check} would look at, such as reading a file in its folder.
	 *
	 * <p>
	 * Who the caller is comes from the thread and the call stack, as it does for a
	 * method call. One of these needs the level:
	 * </p>
	 * <ul>
	 * <li>the user signed in on the thread, or on a pooled thread with none the
	 * user of the insight the thread names;</li>
	 * <li>the app whose custom code is calling, which has EDIT on its own
	 * project;</li>
	 * <li>the agent whose run is going on this thread.</li>
	 * </ul>
	 *
	 * @param projectId the project
	 * @param required  the level needed: READ_ONLY to read, EDIT to write
	 * @throws IllegalArgumentException when none of them has the level
	 */
	public static void requireProjectPermission(String projectId, AccessPermissionEnum required) {
		// The Java worker has no security database, and has only the projects that the
		// server gave it for the insight it runs
		if (!SecurityCachedAccessUtils.isSecurityDatabaseLoaded()) {
			return;
		}
		User user = ThreadStore.getUser();
		// The insight a thread names is trusted only when no project's custom code is
		// on the stack
		if (user == null && !PlatformOperation.projectCodeIsOnTheStack()) {
			user = userFromInsight(null);
		}
		if (user != null && covers(SecurityCachedAccessUtils.getUserPermission(user, projectId, true), required)) {
			return;
		}
		// The user's own permission is not enough, so the one the project gives the app
		// or the agent decides. Custom code never acts as the agent, and runs only for
		// the user signed in on the thread
		Caller caller = Caller.fromStack();
		AccessPermissionEnum delegated;
		if (caller.kind() == CallerKind.PROJECT_CODE) {
			delegated = user == null ? null : appPermission(caller.projectId(), projectId, true);
		} else {
			delegated = agentPermission(AgentRunOperation.runningAgent(), projectId, true);
		}
		if (!covers(delegated, required)) {
			throw new IllegalArgumentException("User does not have permission for this project");
		}
	}

	/**
	 * The level a method needs: the one its {@link EngineAccess} gives. A method
	 * with none is one the proxy takes from an interface that is not an engine's
	 * own. The reactor methods of a function engine need READ_ONLY. Closing needs
	 * READ_ONLY from the platform, which closes an engine to sync its files, and
	 * OWNER from a project's custom code. Any other method needs OWNER.
	 *
	 * @param method an interface method of the proxy
	 * @return the level every call needs and the level for a call a project's
	 *         custom code makes itself
	 */
	static RequiredLevels requiredLevelsOf(Method method) {
		EngineAccess access = method.getAnnotation(EngineAccess.class);
		if (access != null) {
			AccessPermissionEnum level = access.value();
			AccessPermissionEnum[] projectCode = access.projectCode();
			return new RequiredLevels(level, projectCode.length == 0 ? level : projectCode[0]);
		}
		if (method.getDeclaringClass() == IReactor.class) {
			return READ_ONLY_LEVELS;
		}
		return CLOSE.equals(method.getName()) && method.getParameterCount() == 0 ? CLOSE_LEVELS : OWNER_LEVELS;
	}

	/**
	 * The app, agent or engine making a call the signed in user holds the level
	 * for, so a model can count the call against its App Limit or Engine Limit.
	 * Most engines give no app or engine a permission, and the call stack is read
	 * only on one that does. The first of these the engine gives a permission to:
	 * the app whose custom code is calling; for an engine's own code, that engine,
	 * then the app whose custom code made the engine's call, then the agent whose
	 * run is going on this thread; for the platform, that agent.
	 *
	 * @param engineId the engine being called
	 * @return the app, agent or engine; null when the engine gives none of them a
	 *         permission
	 */
	private static EngineGrantee granteeMakingTheCall(String engineId) {
		// The engine gives no app, agent or engine a permission, so there is no one to
		// name and no need to read the call stack
		if (!SecurityCachedAccessUtils.givesADelegatedPermission(engineId, false)) {
			return null;
		}
		Caller caller = Caller.fromStack();
		// Everyone the call could be counted for, the one nearest the call first
		List<EngineGrantee> candidates = new ArrayList<>();
		if (caller.kind() == CallerKind.PROJECT_CODE) {
			// An app's custom code is calling, so it can only be that app
			if (caller.projectId() != null) {
				candidates.add(EngineGrantee.ofProject(caller.projectId()));
			}
		} else {
			// An engine's own code is calling: that engine, then the app whose custom code
			// made the call the engine is answering
			if (caller.kind() == CallerKind.ENGINE && caller.engine() != null && !caller.engine().isProject()) {
				candidates.add(caller.engine());
				if (caller.originAppId() != null) {
					candidates.add(EngineGrantee.ofProject(caller.originAppId()));
				}
			}
			// The agent whose run is going on this thread,
			// whether an engine or the platform is calling
			String agentId = AgentRunOperation.runningAgent();
			if (agentId != null) {
				candidates.add(EngineGrantee.ofProject(agentId));
			}
		}
		// The first one the engine really gives a permission to. The others have no
		// limit on the engine that could count the call
		for (EngineGrantee candidate : candidates) {
			if (SecurityCachedAccessUtils.getDelegatedPermission(candidate, engineId, false) != null) {
				return candidate;
			}
		}
		return null;
	}

	/**
	 * Lets an engine's call to another engine through with no permission the other
	 * engine gives it when the engine calls itself, the engine answering is a
	 * project, whose own code is the platform's, the other engine is a venv engine,
	 * which only hands out where its Python runs, or the method needs READ_ONLY and
	 * the other engine is public, as everyone may read it.
	 *
	 * @param calling     the engine calling, or null when the engine acting is not
	 *                    known
	 * @param engineId    the engine called
	 * @param catalogType its catalog type
	 * @param required    the level the call needs
	 * @return why the call goes through, or null when it needs a permission
	 */
	private static EngineAccessDecision allowedWithoutPermission(EngineGrantee calling, String engineId,
			IEngine.CATALOG_TYPE catalogType, AccessPermissionEnum required) {
		// A project is answering the call this one is made in. Its own class is the
		// platform's, not the app's custom code, which was handled before this
		if (calling != null && calling.isProject()) {
			return EngineAccessDecision.of(EngineAccessReason.PLATFORM, "rule", "PROJECT_ENGINE");
		}
		// The engine is calling itself through its own proxy
		if (calling != null && engineId.equals(calling.engineId())) {
			return EngineAccessDecision.of(EngineAccessReason.PLATFORM, "rule", "ENGINE_ITSELF");
		}
		// A venv engine only hands out where its Python runs
		if (catalogType == IEngine.CATALOG_TYPE.VENV) {
			return EngineAccessDecision.of(EngineAccessReason.PLATFORM, "rule", "VENV");
		}
		// Everyone may read a public engine, so an engine may too
		if (required == AccessPermissionEnum.READ_ONLY && SecurityCachedAccessUtils.isPublic(engineId)) {
			return EngineAccessDecision.of(EngineAccessReason.PUBLIC, "level",
					AccessPermissionEnum.READ_ONLY.getLevelName());
		}
		// The engine needs a permission it was not given
		return null;
	}

	/**
	 * Whether a level is at least the one needed.
	 *
	 * @param held     the level someone has, or null for none
	 * @param required the level the call needs
	 * @return whether the level held is the same or higher
	 */
	private static boolean covers(AccessPermissionEnum held, AccessPermissionEnum required) {
		// The ids run from OWNER 1 to READ_ONLY 3,
		// so the lower number is the higher level
		return held != null && held.getId() <= required.getId();
	}

	/**
	 * The level an app's custom code has on an engine or a project, whoever the
	 * user is: EDIT on the app's own project, otherwise the permission the engine
	 * or project gives the app.
	 *
	 * <p>
	 * On its own project the level is EDIT, not one read from the security
	 * database, which never holds a permission a project gives itself:
	 * </p>
	 *
	 * <ul>
	 * <li>READ_ONLY would be too low. The code uses its project's insights database
	 * and Python process, which need EDIT from custom code, and most people who run
	 * an app can only view it.</li>
	 * <li>OWNER would be too high. It would let the code read the project's
	 * settings and secrets, or delete the project.</li>
	 * </ul>
	 *
	 * @param appId           the app whose custom code is acting, or null
	 * @param targetId        the engine or project called
	 * @param targetIsProject whether the target is a project
	 * @return the level, or null for none
	 */
	private static AccessPermissionEnum appPermission(String appId, String targetId, boolean targetIsProject) {
		if (appId == null) {
			return null;
		}
		// The app's code is calling the project it belongs to. An engine with the
		// same id is not that project
		boolean targetIsTheAppItself = targetIsProject && appId.equals(targetId);
		if (targetIsTheAppItself) {
			return AccessPermissionEnum.EDIT;
		}
		return SecurityCachedAccessUtils.getDelegatedPermission(EngineGrantee.ofProject(appId), targetId,
				targetIsProject);
	}

	/**
	 * The level an agent's run has on an engine or a project through the agent: the
	 * permission the engine or project gives the agent.
	 *
	 * @param agentId         the agent whose run is going on this thread, or null
	 * @param targetId        the engine or project called
	 * @param targetIsProject whether the target is a project
	 * @return the level, or null for none
	 */
	private static AccessPermissionEnum agentPermission(String agentId, String targetId, boolean targetIsProject) {
		if (agentId == null) {
			return null;
		}
		return SecurityCachedAccessUtils.getDelegatedPermission(EngineGrantee.ofProject(agentId), targetId,
				targetIsProject);
	}

	/**
	 * The user a call the platform makes on a thread with no signed in user is made
	 * for: the user of the insight or room the call carries, or else of the insight
	 * the thread names, which is how a pooled thread names its user. A project's
	 * custom code has only the user signed in on the thread.
	 *
	 * @param args the call's arguments, or null
	 * @return the user, or null when the call is made for none
	 */
	private static User userFromInsight(Object[] args) {
		Insight insight = null;
		// The insight the call was given, or the one of the room it was given
		if (args != null) {
			for (Object arg : args) {
				if (arg instanceof Insight) {
					insight = (Insight) arg;
					break;
				}
				if (arg instanceof Room room && room.getInsight() != null) {
					insight = room.getInsight();
					break;
				}
			}
		}
		// The call was given neither, so the insight the thread names
		if (insight == null) {
			String insightId = ThreadStore.getInsightId();
			insight = insightId == null ? null : InsightStore.getInstance().get(insightId);
		}
		return insight == null ? null : insight.getUser();
	}

	/**
	 * Whether a project's custom code called the proxy itself, rather than through
	 * a platform or engine class. Only then does a method need its level for
	 * project code.
	 *
	 * @return whether the first platform or project class below the proxy is a
	 *         project's
	 */
	private static boolean directCallerIsProjectCode() {
		return STACK.walk(frames -> {
			StackWalker.StackFrame directCaller = firstCallerFrame(frames.iterator());
			return directCaller != null && SandboxedClassLoading.isProjectClass(directCaller.getDeclaringClass());
		});
	}

	/**
	 * Moves past the guard, the proxy handler and the proxy, then past the classes
	 * of the JDK and of shared libraries, to the first frame of a class that is the
	 * platform's or a project's.
	 *
	 * @param frames the frames of the stack, from the top
	 * @return that frame, or null when the stack has none
	 */
	private static StackWalker.StackFrame firstCallerFrame(Iterator<StackWalker.StackFrame> frames) {
		// The top of the stack is always the same three layers,
		// in this order: this guard, the proxy's handler, the
		// proxy. passed says how many of them are behind us
		int passed = 0;
		while (frames.hasNext()) {
			StackWalker.StackFrame frame = frames.next();
			Class<?> frameClass = frame.getDeclaringClass();
			if (passed == 0) {
				// This guard, and the JDK's stack walking it runs
				// through, whose classes have no class loader
				if (isGuard(frameClass) || frameClass.getClassLoader() == null) {
					continue;
				}
				passed = 1;
			}
			if (passed == 1) {
				// The handler that asked for the check
				if (frameClass == PipelineInvocationHandler.class) {
					continue;
				}
				passed = 2;
			}
			if (passed == 2) {
				// The proxy the caller called
				if (Proxy.isProxyClass(frameClass)) {
					continue;
				}
				passed = 3;
			}
			// Below the proxy is the caller. The JDK's and shared
			// libraries' classes are passed over, so a call made through a
			// lambda or a stream still belongs to the class that used it
			if (SandboxedClassLoading.isProjectClass(frameClass) || isPlatform(frameClass)) {
				return frame;
			}
		}
		return null;
	}

	/**
	 * Whether a class is this guard or one nested in it, whose frames are at the
	 * top of every stack it reads.
	 *
	 * @param candidate a class on the call stack
	 * @return whether it is the guard's
	 */
	private static boolean isGuard(Class<?> candidate) {
		return candidate == EngineAccessGuard.class || candidate.getNestHost() == EngineAccessGuard.class;
	}

	/**
	 * Whether a class is SEMOSS's own, by its package. A project's classes are told
	 * apart by their class loader, which is checked first.
	 *
	 * @param candidate a class on the call stack
	 * @return whether its package is the platform's
	 */
	private static boolean isPlatform(Class<?> candidate) {
		return candidate.getName().startsWith(PLATFORM_PACKAGE);
	}

	/**
	 * Whether a class is a reactor a user runs, which ends the search for an engine
	 * that is acting: what such a reactor does inside an engine's call, as a tool
	 * of a project or a function engine does, is done for the user. The reactors of
	 * an engine's own pipeline are not, since the engine runs them on every call.
	 *
	 * @param candidate a platform class
	 * @return whether the class is a reactor outside an engine's pipeline
	 */
	private static boolean isReactorTheUserRuns(Class<?> candidate) {
		return IReactor.class.isAssignableFrom(candidate) && !IInputReactor.class.isAssignableFrom(candidate)
				&& !IOutputReactor.class.isAssignableFrom(candidate);
	}

	/**
	 * Whether a frame is one of the getters that load an engine or project
	 * ({@link #LOADERS}).
	 *
	 * @param frame a frame of the call stack
	 * @return whether the frame is a loader's
	 */
	private static boolean isLoader(StackWalker.StackFrame frame) {
		Class<?> frameClass = frame.getDeclaringClass();
		return (frameClass == Utility.class || frameClass == InternalUtility.class)
				&& LOADERS.contains(frame.getMethodName());
	}

	/**
	 * Adds a detail to a refusal's Activity Log row, leaving out one that has no
	 * value.
	 *
	 * @param details the details so far
	 * @param key     the detail's name
	 * @param value   its value, or null
	 */
	private static void putIfPresent(Map<String, Object> details, String key, String value) {
		if (value != null) {
			details.put(key, value);
		}
	}

	/**
	 * The refusal of a call, which is logged here and recorded by the proxy: the
	 * message the caller gets, and the level the call needed and who made it.
	 *
	 * @param engineId        the engine or project called
	 * @param targetIsProject whether it is a project
	 * @param method          the method called
	 * @param required        the level the call needed
	 * @param user            the signed in user, or null
	 * @param caller          who was acting
	 * @return the refusal to throw
	 */
	private static EngineAccessRefusedException refused(String engineId, boolean targetIsProject, Method method,
			AccessPermissionEnum required, User user, Caller caller) {
		String kind = targetIsProject ? "Project " : "Engine ";
		String level = required.getLevelName();
		// The platform calling for no user points at platform code that should run
		// inside a platform operation, so it is a warning that names the class. Any
		// other refusal is expected and logged as information
		if (user == null && caller.kind() == CallerKind.PLATFORM) {
			classLogger.warn("Refused {} on {}{}: the platform made the call with no signed in user and outside a "
					+ "platform operation, from {}", method.getName(), kind, engineId, caller.className());
		} else {
			classLogger.info(
					"Refused {} on {}{}: needs {}, user signed in = {}, calling project = {}, calling engine = {}, "
							+ "app behind the calling engine = {}, agent run = {}, called from {}",
					method.getName(), kind, engineId, level, user != null, caller.projectId(),
					caller.engine() == null ? null : caller.engine().engineId(), caller.originAppId(),
					AgentRunOperation.runningAgent(), caller.className());
		}
		String agentId = AgentRunOperation.runningAgent();
		boolean engineIsCalling = caller.kind() == CallerKind.ENGINE && !targetIsProject;
		// What the Activity Log shows for the refusal: the level needed, whose work the
		// call was, and the app, engine and agent involved
		Map<String, Object> details = new LinkedHashMap<>();
		details.put("levelNeeded", level);
		details.put("via", caller.kind() == CallerKind.PROJECT_CODE ? EngineAccessDecision.VIA_APP_CODE
				: engineIsCalling ? EngineAccessDecision.VIA_ENGINE_CODE
						: agentId != null ? EngineAccessDecision.VIA_AGENT_RUN : EngineAccessDecision.VIA_PLATFORM);
		putIfPresent(details, "appId",
				caller.kind() == CallerKind.PROJECT_CODE ? caller.projectId() : caller.originAppId());
		putIfPresent(details, "callingEngineId", caller.engine() == null ? null : caller.engine().engineId());
		putIfPresent(details, "agentId", caller.kind() == CallerKind.PROJECT_CODE ? null : agentId);
		// The message names everyone whose permission was looked at and did not cover
		// the call. It never says whether the engine or project exists, so an id cannot
		// be tested by calling it
		if (caller.kind() == CallerKind.PROJECT_CODE && user == null) {
			return new EngineAccessRefusedException(
					"A custom reactor needs a signed in user to call " + method.getName() + " on " + kind + engineId,
					details);
		}
		if (caller.kind() == CallerKind.PROJECT_CODE) {
			return new EngineAccessRefusedException(
					kind + engineId + " does not exist or neither the user nor the app has " + level
							+ " permission on it, which a custom reactor needs to call " + method.getName(),
					details);
		}
		// From here on, an agent's run is named when one made the call
		String agent = agentId == null ? "" : " nor agent " + agentId + ", whose run made the call,";
		if (engineIsCalling) {
			String calling = caller.engine() == null ? "the calling engine" : "engine " + caller.engine().engineId();
			String app = caller.originAppId() == null ? ""
					: " nor app " + caller.originAppId() + ", whose custom reactor made the call,";
			return new EngineAccessRefusedException(kind + engineId + " does not exist or neither the user nor "
					+ calling + app + agent + " has " + level + " permission on it", details);
		}
		if (agentId != null) {
			return new EngineAccessRefusedException(kind + engineId + " does not exist or neither the user" + agent
					+ " has " + level + " permission on it", details);
		}
		return new EngineAccessRefusedException(
				kind + engineId + " does not exist or user does not have " + level + " permission on it", details);
	}

	/**
	 * The levels of one method.
	 *
	 * @param forEveryCall   what every call needs, whoever makes it
	 * @param forProjectCode what is needed when a project's custom code makes the
	 *                       call itself
	 */
	record RequiredLevels(AccessPermissionEnum forEveryCall, AccessPermissionEnum forProjectCode) {
	}

	/**
	 * Whose work a call is.
	 */
	private enum CallerKind {
		PROJECT_CODE, ENGINE, ENGINE_LOADER, PLATFORM
	}

	/**
	 * What the call stack says about who is acting.
	 *
	 * @param kind        whose work the call is
	 * @param projectId   the project whose custom code is calling, or null
	 * @param engine      the engine acting, when an engine is: the one answering
	 *                    the proxy call nearest on the stack, or the one being
	 *                    opened; null when that is not known
	 * @param originAppId when an engine answering a proxy call is acting, the app
	 *                    whose custom code made that call, directly or through
	 *                    other engines' calls ({@link #originAppOf}); null
	 *                    otherwise
	 * @param className   the name of the first platform or project class below the
	 *                    proxy, for the log
	 */
	private record Caller(CallerKind kind, String projectId, EngineGrantee engine, String originAppId,
			String className) {

		/**
		 * Reads the call stack from the proxy down until a class says whose work the
		 * call is. The first of these decides: a project's custom code, another proxy
		 * call or an engine being opened, the platform loading an engine or project, or
		 * a reactor the user runs. With none of them, it is the platform.
		 *
		 * @return who is acting
		 */
		static Caller fromStack() {
			return STACK.walk(frames -> {
				Iterator<StackWalker.StackFrame> each = frames.iterator();
				// Start at the class that called the proxy, and
				// read down until a class says whose work this is
				StackWalker.StackFrame frame = firstCallerFrame(each);
				String className = frame == null ? null : frame.getDeclaringClass().getName();
				boolean anEngineIsActing = false;
				while (frame != null) {
					Class<?> frameClass = frame.getDeclaringClass();
					// A class of a project's custom code comes first, so the call is that
					// project's. projectIdOf names the project whose class loader loaded it
					if (SandboxedClassLoading.isProjectClass(frameClass)) {
						return new Caller(CallerKind.PROJECT_CODE, SandboxedClassLoading.projectIdOf(frameClass), null,
								null, className);
					}
					// Another proxy call comes first, so the engine answering that call is making
					// this one. actingEngine names the engine, and originAppOf reads on down for
					// the app whose custom code made the call it is answering
					if (frameClass == PipelineInvocationHandler.class) {
						return new Caller(CallerKind.ENGINE, null, RunningEngineCall.actingEngine(), originAppOf(each),
								className);
					}
					// The getter that loads engines and projects comes first. With an engine's
					// class above it, the engine is making the call from its own open; otherwise
					// the platform is loading
					if (isLoader(frame)) {
						return anEngineIsActing && RunningEngineCall.isOpening()
								? new Caller(CallerKind.ENGINE, null, RunningEngineCall.actingEngine(), null, className)
								: new Caller(CallerKind.ENGINE_LOADER, null, null, null, className);
					}
					// An engine's own class: an engine is acting, but which one is known only at
					// the proxy call or the loader further down
					if (IEngine.class.isAssignableFrom(frameClass) && !Proxy.isProxyClass(frameClass)) {
						anEngineIsActing = true;
					} else if (isReactorTheUserRuns(frameClass)) {
						// A reactor the user runs is the platform
						// working for the user, whatever is below it
						break;
					}
					frame = each.hasNext() ? each.next() : null;
				}
				// No proxy call or loader was found. An engine's class was seen but which
				// engine is not known, or it is simply the platform
				return new Caller(anEngineIsActing ? CallerKind.ENGINE : CallerKind.PLATFORM, null, null, null,
						className);
			});
		}

		/**
		 * Reads on down the stack, below the proxy handler of the engine acting, for
		 * the app whose custom code made the call that engine answers. The engines' own
		 * code, their proxies and the checks of their pipelines are passed over, so an
		 * app's call to a model that runs a guardrail, which asks a judge model, is
		 * still that app's work at every step. A reactor the user runs, or the platform
		 * loading an engine, ends the search: the call below it is the platform's,
		 * checked as the user, as the call that started the chain was.
		 *
		 * @param frames the frames below the acting engine's proxy handler
		 * @return the app's id, or null when no app's custom code made the call
		 */
		private static String originAppOf(Iterator<StackWalker.StackFrame> frames) {
			while (frames.hasNext()) {
				StackWalker.StackFrame frame = frames.next();
				Class<?> frameClass = frame.getDeclaringClass();
				// The app's custom code that started the chain of engine calls
				if (SandboxedClassLoading.isProjectClass(frameClass)) {
					return SandboxedClassLoading.projectIdOf(frameClass);
				}
				// Still inside the chain: an engine, its proxy or its proxy's handler
				if (frameClass == PipelineInvocationHandler.class || Proxy.isProxyClass(frameClass)
						|| IEngine.class.isAssignableFrom(frameClass)) {
					continue;
				}
				// The platform is between the engines and
				// whatever is below, so no app made the call
				if (isLoader(frame) || isReactorTheUserRuns(frameClass)) {
					return null;
				}
			}
			return null;
		}
	}

}
