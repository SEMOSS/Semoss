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
package prerna.util;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.net.URL;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.objectweb.asm.AnnotationVisitor;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.ConstantDynamic;
import org.objectweb.asm.FieldVisitor;
import org.objectweb.asm.Handle;
import org.objectweb.asm.Label;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;

/**
 * Loads a project's compiled classes, such as its custom reactors, from the
 * project's own folder and applies the project sandbox to them.
 *
 * <p>
 * The sandbox has two kinds of rules. A class on the block list cannot be
 * loaded at all ({@link #isReflectionApiBlocked(String)}), and the calls a
 * class makes are rewritten before the class is defined
 * ({@link #applyBytecodeTransformations(byte[])}). The loaders of a project's
 * jars and Maven dependencies use the same two methods, so the rules are the
 * same for all of a project's code.
 * </p>
 */
public class SemossClassLoader extends ClassLoader {

	private static final Logger classLogger = LogManager.getLogger(SemossClassLoader.class);

	/**
	 * Platform classes project reactor code can never use: DIHelper holds every
	 * loaded engine and the RDF_Map, SystemEngineRegistry holds the system
	 * databases, SecretRedactor holds the secret values engines loaded,
	 * InternalUtility holds the helpers that act with the platform's authority,
	 * EngineProxyFactory and PipelineInvocationHandler build the proxy that checks
	 * every call to an engine, EngineAccessGuard is that check, RunningEngineCall
	 * keeps which engine is answering a call and whose permission the call uses,
	 * PlatformOperation marks the platform's own work, which that check lets
	 * through, AgentRunOperation marks an agent's run, whose calls the check lets
	 * use the agent's permissions, and InsightStore holds every open insight of
	 * every user, with the user it belongs to. LocalMasterConceptIdHash,
	 * SystemProjectSeeder and SystemDatabaseSchemaUtils work on the system
	 * databases for the platform's own start up. EngineCloneUtility copies any
	 * engine, with its stored secrets, InsightsRDBMSUtils opens any app's insights
	 * database, ProjectRemoteMCP points any project's MCP at an external server,
	 * PrivateKeyJwtProfile reads signing approvals for the server, and
	 * EngineSyncUtility and ProjectSyncUtility close any open engine, hold the lock
	 * that loads an engine or a project, and keep every engine's cached metamodel,
	 * all for the reactors that check the user first. AbstractFileWatcher and the
	 * smss watchers that extend it, ProjectWatcher, SMSSWebWatcher and
	 * SMSSNoInitEngineWatcher, load and register every engine and project the
	 * server finds at start up. SmssFile changes the smss file of any engine or
	 * project. LocalFileSystemStorageEngine reads and writes any folder of the
	 * server its settings name, which only an admin can register. Project code gets
	 * such a storage from {@code Utility.getStorage} like any other.
	 */
	private static final Set<String> BLOCKED_PLATFORM_CLASSES = Set.of("prerna.util.DIHelper",
			"prerna.util.SystemEngineRegistry", "prerna.security.SecretRedactor", "prerna.util.InternalUtility",
			"prerna.engine.impl.pipeline.EngineProxyFactory", "prerna.engine.impl.pipeline.PipelineInvocationHandler",
			"prerna.engine.impl.pipeline.EngineAccessGuard", "prerna.engine.impl.pipeline.PlatformOperation",
			"prerna.engine.impl.pipeline.RunningEngineCall", "prerna.engine.impl.pipeline.AgentRunOperation",
			"prerna.om.InsightStore", "prerna.util.LocalMasterConceptIdHash", "prerna.util.SystemProjectSeeder",
			"prerna.util.SystemDatabaseSchemaUtils", "prerna.util.EngineCloneUtility", "prerna.util.InsightsRDBMSUtils",
			"prerna.util.EngineSyncUtility", "prerna.util.ProjectSyncUtility", "prerna.util.AbstractFileWatcher",
			"prerna.util.ProjectWatcher", "prerna.util.SMSSWebWatcher", "prerna.util.SMSSNoInitEngineWatcher",
			"prerna.project.impl.ProjectRemoteMCP", "prerna.project.impl.ProjectExternalAgent",
			"prerna.project.impl.PrivateKeyJwtProfile",
			"prerna.engine.impl.SmssFile", "prerna.engine.impl.storage.LocalFileSystemStorageEngine");

	/**
	 * Platform packages project reactor code can never use, as name prefixes: the
	 * secret store connectors hand out the stored secrets of any engine or insight.
	 */
	private static final List<String> BLOCKED_PLATFORM_PACKAGES = List.of("prerna.io.connector.secrets.");

	/**
	 * The platform packages whose classes work on a system database directly, as
	 * internal name prefixes: the security database, the local master, the
	 * scheduler, themes, user tracking, prompts, notifications, collaboration, the
	 * audit logs and the model inference logs. Their static methods read and write
	 * the database for whoever calls them, and the reactors and endpoints that call
	 * them check the user first. Project reactor code reaches the system databases
	 * through those reactors and through {@link prerna.auth.CustomReactorSecurity},
	 * so it cannot call a static method of these classes or extend one.
	 */
	private static final List<String> SYSTEM_DATABASE_PACKAGES = List.of("prerna/auth/utils/", "prerna/usertracking/",
			"prerna/theme/", "prerna/masterdatabase/", "prerna/engine/logging/",
			"prerna/engine/impl/model/inferencetracking/", "prerna/prompt/", "prerna/notifications/",
			"prerna/collaboration/", "prerna/reactor/scheduler/", "prerna/reactor/agent/run/",
			"prerna/reactor/automation/run/");

	/**
	 * Single classes that work on a system database for whoever calls them, out of
	 * a package whose other classes do not, by internal name: the two JDBC log
	 * appenders, and the Microsoft directory lookup, which adds directory users to
	 * the security database. Project reactor code searches the directory through
	 * {@link prerna.auth.CustomReactorSecurity}.
	 */
	private static final Set<String> SYSTEM_DATABASE_CLASSES = Set.of("prerna/logging/AuditLogsJDBCAppender",
			"prerna/logging/ServerLogsJDBCAppender", "prerna/io/connector/ms/MicrosoftGraphUserLookup");

	/**
	 * The package of the security utilities, as an internal name prefix. Project
	 * reactor code creates no object of their classes.
	 */
	private static final String SECURITY_UTILITIES_PACKAGE = "prerna/auth/utils/";

	/**
	 * How the name of a security utility method starts when project reactor code
	 * can still call it directly: each answers a question about what a user may do,
	 * or about a rule an admin set, and changes nothing. These direct calls are
	 * deprecated in custom reactors, which ask
	 * {@link prerna.auth.CustomReactorSecurity} instead, and the compile output
	 * says so beside each one.
	 */
	private static final List<String> ACCESS_QUESTION_PREFIXES = List.of("userCan", "userIs", "userHas", "userGroupCan",
			"adminOnly", "adminSet");

	/**
	 * The method of {@link prerna.auth.CustomReactorSecurity} a custom reactor
	 * calls in place of a direct call, by the internal name of the class that
	 * declares the direct call and the method's name. The compile output names it
	 * beside each such call.
	 */
	static final Map<String, String> CUSTOM_REACTOR_SECURITY_REPLACEMENTS = Map.ofEntries(
			Map.entry("prerna/auth/utils/SecurityEngineUtils.userCanViewEngine", "userCanViewEngine"),
			Map.entry("prerna/auth/utils/SecurityEngineUtils.userCanEditEngine", "userCanEditEngine"),
			Map.entry("prerna/auth/utils/SecurityEngineUtils.userIsOwner", "userIsEngineOwner"),
			Map.entry("prerna/auth/utils/SecurityProjectUtils.userCanViewProject", "userCanViewProject"),
			Map.entry("prerna/auth/utils/SecurityProjectUtils.userCanEditProject", "userCanEditProject"),
			Map.entry("prerna/auth/utils/SecurityProjectUtils.userIsOwner", "userIsProjectOwner"),
			Map.entry("prerna/auth/utils/SecurityInsightUtils.userCanViewInsight", "userCanViewInsight"),
			Map.entry("prerna/auth/utils/SecurityInsightUtils.userCanEditInsight", "userCanEditInsight"),
			Map.entry("prerna/auth/utils/SecurityQueryUtils.userIsExporter", "userIsExporter"),
			Map.entry("prerna/auth/utils/SecurityQueryUtils.userIsPublisher", "userIsPublisher"),
			Map.entry("prerna/auth/utils/AbstractSecurityUtils.adminSetExporter", "adminSetExporter"),
			Map.entry("prerna/auth/utils/SecurityQueryUtils.searchForUser", "searchUsers"),
			Map.entry("prerna/io/connector/ms/MicrosoftGraphUserLookup.searchUsers", "searchUsers"));

	/**
	 * The package of the wrappers that iterate a query's results, as an internal
	 * name prefix. A wrapper holds the connection, statement and result set of the
	 * engine it reads, so a project class cannot extend one.
	 */
	private static final String QUERY_WRAPPER_PACKAGE = "prerna/rdf/engine/wrappers/";

	/**
	 * The package every platform class is in.
	 */
	private static final String PLATFORM_PACKAGE = "prerna.";

	/**
	 * How the name of a platform class that requires an admin starts. Project
	 * reactor code can never use one.
	 */
	private static final String ADMIN_CLASS_PREFIX = "Admin";

	/**
	 * The platform class behind every admin action, blocked with the classes whose
	 * name starts with {@link #ADMIN_CLASS_PREFIX}.
	 */
	private static final String ADMIN_UTILS_CLASS = "prerna.auth.utils.SecurityAdminUtils";

	/**
	 * JDK packages project reactor code can never use, as name prefixes. Each acts
	 * for whoever calls it, without the caller naming a class the rest of the block
	 * list covers: it calls methods or builds objects by name (java.beans), reaches
	 * into the JVM and other processes (javax.management, jdk.jfr,
	 * java.lang.instrument, com.sun.tools), compiles or runs source (javax.tools,
	 * jdk.jshell), calls native code (java.lang.foreign), looks up remote objects
	 * (javax.naming, java.rmi, javax.sql.rowset), signs in to a directory or
	 * Kerberos server (javax.security.auth.login, com.sun.security.auth,
	 * javax.security.sasl, org.ietf.jgss), or opens network connections
	 * (java.net.http, javax.net, com.sun.net.httpserver, javax.print), or fetches
	 * the XML documents a catalog names (javax.xml.catalog).
	 */
	private static final List<String> BLOCKED_JDK_PACKAGES = List.of("java.beans.", "javax.management.", "jdk.jfr.",
			"java.lang.instrument.", "com.sun.tools.", "javax.tools.", "jdk.jshell.", "java.lang.foreign.",
			"javax.naming.", "java.rmi.", "javax.sql.rowset.", "javax.security.auth.login.", "com.sun.security.auth.",
			"javax.security.sasl.", "org.ietf.jgss.", "java.net.http.", "javax.net.", "com.sun.net.httpserver.",
			"javax.print.", "javax.xml.catalog.");

	/**
	 * JDK classes project reactor code can never use, by full name; their nested
	 * classes are blocked with them. ProcessHandle lists every process on the host
	 * with its command line. The channel, handler and connection classes open
	 * network connections. FileHandler writes log files wherever its pattern
	 * points. The DOM load classes and the SAX1 ParserFactory read an XML document
	 * with a parser the sandbox does not set up. ProxySelector, Authenticator,
	 * CookieHandler, CookieManager and ResponseCache install a hook the whole JVM's
	 * HTTP traffic then goes through. NetworkInterface lists the host's network
	 * interfaces and addresses.
	 */
	private static final Set<String> BLOCKED_JDK_CLASSES = Set.of("java.lang.ProcessHandle",
			"java.nio.channels.AsynchronousSocketChannel", "java.nio.channels.AsynchronousServerSocketChannel",
			"java.util.logging.SocketHandler", "java.util.logging.FileHandler", "org.w3c.dom.ls.LSParser",
			"org.w3c.dom.ls.LSInput", "org.w3c.dom.ls.LSResourceResolver", "org.xml.sax.helpers.ParserFactory",
			"java.net.URLConnection", "java.net.HttpURLConnection", "java.net.JarURLConnection",
			"java.net.ProxySelector", "java.net.Authenticator", "java.net.CookieHandler", "java.net.CookieManager",
			"java.net.ResponseCache", "java.net.NetworkInterface");

	/**
	 * The access token setters that change who a signed in user is: the id, the
	 * login type, the groups and the lock.
	 */
	private static final Set<String> IDENTITY_SETTERS = Set.of("setId", "setProvider", "setUserGroups",
			"setUserGroupType", "setLocked");

	/**
	 * The ThreadStore methods that change what the thread says about the request it
	 * serves: the signed in user, the insight, session, route and job, the context
	 * project, the local host details and scheduler mode, the whole map at once,
	 * and removing it. Project reactor code reads the thread's values and never
	 * changes them, since the engine access check reads the user from there. The
	 * session id stays with the platform as well.
	 */
	private static final Set<String> THREAD_STORE_CHANGES = Set.of("setUser", "setThreadMapObject", "getTheadMapObject",
			"getSessionId", "setInsightId", "setSessionId", "setRouteId", "setJobId", "setSchedulerMode",
			"setLocalHostname", "setLocalProtocol", "setLocalPort", "setContextProjectIdOverride",
			"setContextProjectNameOverride", "clearContextProjectOverride", "remove");

	/**
	 * Calls project reactor code cannot make, by owner then method name. Each is
	 * replaced with a call that throws, whichever platform class the call names it
	 * through, and a project class cannot extend an owner or a class that inherits
	 * from one. They load native code (load, loadLibrary), open a network
	 * connection (URL.getContent), change something for every user of the JVM (its
	 * standard streams, URL handlers, security providers, registered JDBC drivers,
	 * time zone and locale), change who the signed in user is or which request the
	 * thread serves, or hand out the SAX1 parser under a SAX parser. They look up a
	 * host name or probe an address, which sends a request of the project's
	 * choosing to a name server or a host (InetAddress), or put a handler or filter
	 * of the project's on the JVM's own logging, which then sees what every user's
	 * work logs, or take the platform's off (the java.util.logging Logger and
	 * LogManager). The calls each shared library cannot make are listed in its
	 * sandbox class and added here.
	 */
	private static final Map<String, Set<String>> BLOCKED_CALLS = withLibraryRules(
			Map.ofEntries(Map.entry("java/lang/System", Set.of("load", "loadLibrary", "setIn", "setOut", "setErr")),
					Map.entry("java/lang/Runtime", Set.of("load", "loadLibrary")),
					Map.entry("java/net/URL", Set.of("getContent", "setURLStreamHandlerFactory")),
					Map.entry("java/security/Security",
							Set.of("addProvider", "insertProviderAt", "removeProvider", "setProperty")),
					Map.entry(
							"java/sql/DriverManager",
							Set.of("registerDriver", "deregisterDriver", "setLogWriter", "setLogStream")),
					Map.entry("java/util/TimeZone", Set.of("setDefault")),
					Map.entry("java/net/InetAddress", Set.of("getByName", "getAllByName", "isReachable")),
					Map.entry("java/util/logging/Logger",
							Set.of("addHandler", "removeHandler", "setFilter", "setParent")),
					Map.entry("java/util/logging/LogManager",
							Set.of("reset", "readConfiguration", "updateConfiguration")),
					Map.entry("java/util/Locale", Set.of("setDefault")),
					Map.entry("prerna/om/Insight", Set.of("setUser")),
					Map.entry("prerna/om/ThreadStore", THREAD_STORE_CHANGES),
					Map.entry("prerna/auth/User",
							Set.of("setAccessToken", "setGlobalAccessToken", "dropAccessToken", "setPrimaryLogin")),
					Map.entry("prerna/auth/AccessToken", IDENTITY_SETTERS),
					Map.entry("prerna/auth/ReadOnlyAccessToken", IDENTITY_SETTERS),
					Map.entry("javax/xml/parsers/SAXParser", Set.of("getParser"))),
			List.of(SandboxedLog4j.BLOCKED_CALLS, SandboxedHikari.BLOCKED_CALLS, SandboxedJackson.BLOCKED_CALLS,
					SandboxedPdfBox.BLOCKED_CALLS, SandboxedPoi.BLOCKED_CALLS));

	/**
	 * Every method name an owner in {@link #BLOCKED_CALLS} refuses, so a call by
	 * any other name needs no look at the superclasses of the class it names.
	 */
	private static final Set<String> BLOCKED_CALL_NAMES = union(List.copyOf(BLOCKED_CALLS.values()));

	/**
	 * Whether a call, as {@code owner.name}, reaches a refused method through a
	 * superclass of the class it names, worked out once per call.
	 */
	private static final Map<String, Boolean> INHERITED_BLOCKED_CALLS = new ConcurrentHashMap<>();

	/**
	 * Whether a class, by internal name, is or inherits from an owner in
	 * {@link #BLOCKED_CALLS}, worked out once per class.
	 */
	private static final Map<String, Boolean> INHERITS_BLOCKED_CALLS = new ConcurrentHashMap<>();

	/**
	 * The package of the query utilities an RDBMS engine hands out
	 * ({@code getQueryUtil()}), as an internal name prefix.
	 */
	private static final String QUERY_UTIL_PACKAGE = "prerna/util/sql/";

	/**
	 * The methods of the query utilities project reactor code cannot call, on any
	 * class of {@link #QUERY_UTIL_PACKAGE}: the ones that read the engine's user
	 * name, password, connection properties and connection URL, and the ones that
	 * change where the engine connects.
	 */
	private static final Set<String> QUERY_UTIL_CONNECTION_MEMBERS = Set.of("getUsername", "getPassword",
			"getAdditionalProps", "getConnectionUrl", "setHostname", "setPort", "setDatabase", "setSchema",
			"setUsername", "setPassword", "setAdditionalProps", "setConnectionUrl");

	/**
	 * Library classes project reactor code can never use, by full name; their
	 * nested classes are blocked with them. Each shared library lists its own in
	 * its sandbox class.
	 */
	private static final Set<String> BLOCKED_LIBRARY_CLASSES = union(List.of(SandboxedMail.BLOCKED_CLASSES));

	/**
	 * The library packages project reactor code shares with the platform, as name
	 * prefixes: org.json and tuples, which need no other rule, and the packages of
	 * Jackson, POI, PDFBox and the mail APIs, listed in their sandbox classes. Any
	 * other library on the platform classpath that a project class names is loaded
	 * as the project's own sandboxed copy.
	 */
	private static final List<String> SHARED_LIBRARY_PACKAGES = concat(
			List.of(List.of("org.json.", "org.javatuples."), SandboxedJackson.SHARED_PACKAGES,
					SandboxedPoi.SHARED_PACKAGES, SandboxedPdfBox.SHARED_PACKAGES, SandboxedMail.SHARED_PACKAGES));

	/**
	 * Library packages shared without their sub-packages, whose other packages hold
	 * the library's internals: Gson and Caffeine's cache and stats packages, which
	 * need no other rule, and the log4j API and HikariCP, listed in their sandbox
	 * classes. Caffeine's other modules, such as its JCache and Guava adapters, are
	 * not shared with it.
	 */
	private static final Set<String> SHARED_LIBRARY_EXACT_PACKAGES = union(List.of(
			Set.of("com.google.gson", "com.google.gson.annotations", "com.google.gson.reflect",
					"com.google.gson.stream"),
			Set.of("com.github.benmanes.caffeine.cache", "com.github.benmanes.caffeine.cache.stats"),
			SandboxedLog4j.SHARED_EXACT_PACKAGES, SandboxedHikari.SHARED_EXACT_PACKAGES));

	/**
	 * Single classes shared out of a package that is not, listed in the sandbox
	 * class of their library.
	 */
	private static final Set<String> SHARED_LIBRARY_CLASSES = union(List.of(SandboxedLog4j.SHARED_CLASSES));

	/**
	 * Single classes kept out of a shared package, so a project gets its own
	 * sandboxed copy, listed in the sandbox class of their library.
	 */
	private static final Set<String> UNSHARED_LIBRARY_CLASSES = union(
			List.of(SandboxedLog4j.UNSHARED_CLASSES, SandboxedJackson.UNSHARED_CLASSES));

	/**
	 * Internal name of the sandbox utility class whose static methods replace calls
	 * in the transformed bytecode.
	 */
	private static final String SANDBOX = "prerna/util/SandboxedJavaExecution";

	/**
	 * The oldest class file version the sandbox writes: Java 5, the first in which
	 * {@code ldc} loads a class constant, which the rewritten calls use to pass the
	 * calling class. A class compiled for an older Java, such as a library built
	 * for Java 1.1, is written at this version and checked by the same verifier.
	 */
	private static final int OLDEST_WRITTEN_VERSION = Opcodes.V1_5;

	/**
	 * Internal name of the sandbox class whose static methods harden the JDK's XML
	 * parsers and check the documents they are pointed at.
	 */
	private static final String SANDBOX_XML = "prerna/util/SandboxedXml";

	/**
	 * Internal name of the sandbox class whose static methods stand in for class
	 * loading: finding a class by name, handing out a loader, and creating a loader
	 * for local jars.
	 */
	private static final String SANDBOX_CLASS_LOADING = "prerna/util/SandboxedClassLoading";

	private static final String CLASS_LOADER = "java/lang/ClassLoader";
	private static final String SECURE_CLASS_LOADER = "java/security/SecureClassLoader";
	private static final String URL_CLASS_LOADER = "java/net/URLClassLoader";
	private static final String SANDBOXED_CLASS_LOADER = "prerna/util/SandboxedClassLoader";
	private static final String PROJECT_JAR_CLASS_LOADER = "prerna/util/SemossProjectJarClassLoader";
	private static final String CLASS_LOADER_DESCRIPTOR = "Ljava/lang/ClassLoader;";
	private static final String CLASS_DESCRIPTOR = "Ljava/lang/Class;";

	/**
	 * The JDK loader classes a project class can extend, each with the sandbox
	 * class it extends instead once rewritten.
	 */
	private static final Map<String, String> LOADER_BASES = Map.of(CLASS_LOADER, SANDBOXED_CLASS_LOADER,
			SECURE_CLASS_LOADER, SANDBOXED_CLASS_LOADER, URL_CLASS_LOADER, PROJECT_JAR_CLASS_LOADER);

	/**
	 * The classes that make up the sandbox. Project reactor code cannot name them:
	 * only the calls the sandbox itself writes into a class reach them.
	 */
	private static final Set<String> SANDBOX_CLASSES = Set.of(SANDBOX, SANDBOX_XML, SANDBOX_CLASS_LOADING,
			"prerna/util/SemossClassLoader", PROJECT_JAR_CLASS_LOADER, "prerna/util/SemossJarClassLoader",
			SANDBOXED_CLASS_LOADER, SandboxedPdfBox.INTERNAL_NAME, SandboxedHikari.INTERNAL_NAME,
			SandboxedJackson.INTERNAL_NAME, SandboxedJackson3.INTERNAL_NAME, SandboxedGson.INTERNAL_NAME,
			"prerna/util/SandboxedLog4j", "prerna/util/SandboxedPoi", "prerna/util/SandboxedMail");

	/**
	 * The JSON mapper classes that read and set an object's members by reflection,
	 * each with the sandbox class whose {@code guarded} method stands in for a
	 * mapper before project reactor code calls it. A call on a mapper class that
	 * extends one of them is treated the same, and a project class cannot extend
	 * one.
	 */
	private static final Map<String, String> JSON_MAPPER_GUARDS = Map.of(SandboxedGson.GSON,
			SandboxedGson.INTERNAL_NAME, SandboxedJackson.OBJECT_MAPPER, SandboxedJackson.INTERNAL_NAME,
			SandboxedJackson.OBJECT_CODEC, SandboxedJackson.INTERNAL_NAME, SandboxedJackson3.OBJECT_MAPPER,
			SandboxedJackson3.INTERNAL_NAME);

	/**
	 * How the internal name of a class that can be a JSON mapper starts.
	 */
	private static final List<String> JSON_MAPPER_PACKAGES = List.of("com/google/gson/", "com/fasterxml/jackson/",
			"tools/jackson/");

	/**
	 * The mapper class in {@link #JSON_MAPPER_GUARDS} a class is or extends, by
	 * internal name, worked out once per class; the empty text for a class that is
	 * no mapper.
	 */
	private static final Map<String, String> JSON_MAPPER_BASES = new ConcurrentHashMap<>();

	private static final String FILE = "java/io/File";
	private static final String FILE_DESCRIPTOR = "Ljava/io/File;";
	private static final String PATH_DESCRIPTOR = "Ljava/nio/file/Path;";
	private static final String STRING_DESCRIPTOR = "Ljava/lang/String;";
	private static final String LIST_DESCRIPTOR = "Ljava/util/List;";
	private static final String URL_DESCRIPTOR = "Ljava/net/URL;";
	private static final String URI_DESCRIPTOR = "Ljava/net/URI;";
	private static final String INPUT_SOURCE_DESCRIPTOR = "Lorg/xml/sax/InputSource;";
	private static final String SOURCE_DESCRIPTOR = "Ljavax/xml/transform/Source;";

	/**
	 * A sandbox method that takes a value and gives back the value to use in its
	 * place.
	 *
	 * @param helper the internal name of the sandbox class
	 * @param method the method
	 * @param type   the descriptor of the value
	 */
	private record ValueRule(String helper, String method, String type) {
	}

	private static final ValueRule PATH_TEXT_RULE = new ValueRule(SANDBOX, "sandboxedPath", STRING_DESCRIPTOR);
	private static final ValueRule PATH_TEXTS_RULE = new ValueRule(SANDBOX, "sandboxedPaths", "[" + STRING_DESCRIPTOR);
	private static final ValueRule SHARED_PATH_RULE = new ValueRule(SANDBOX, "sandboxedSharedPath", STRING_DESCRIPTOR);
	private static final ValueRule SHARED_PATHS_RULE = new ValueRule(SANDBOX, "sandboxedSharedPaths", LIST_DESCRIPTOR);
	private static final ValueRule JDBC_URL_RULE = new ValueRule(SANDBOX, "sandboxedJdbcUrl", STRING_DESCRIPTOR);
	private static final ValueRule DRIVER_SETTING_RULE = new ValueRule(SandboxedHikari.INTERNAL_NAME, "driverSetting",
			STRING_DESCRIPTOR);
	private static final ValueRule FILE_RULE = new ValueRule(SANDBOX, "sandboxedFileValue", FILE_DESCRIPTOR);
	private static final ValueRule SYSTEM_ID_RULE = new ValueRule(SANDBOX_XML, "systemId", STRING_DESCRIPTOR);
	private static final ValueRule SYSTEM_URL_RULE = new ValueRule(SANDBOX_XML, "systemUrl", URL_DESCRIPTOR);
	private static final ValueRule FILE_SYSTEM_URI_RULE = new ValueRule(SANDBOX, "sandboxedFileSystemUri",
			URI_DESCRIPTOR);
	private static final ValueRule INPUT_SOURCE_RULE = new ValueRule(SANDBOX_XML, "inputSource",
			INPUT_SOURCE_DESCRIPTOR);
	private static final ValueRule SOURCE_RULE = new ValueRule(SANDBOX_XML, "source", SOURCE_DESCRIPTOR);

	/**
	 * The rule for each kind of argument that project code hands to the JDK, the
	 * platform or a shared library, by the argument's descriptor: files and paths
	 * follow the path rule, a URL is a local file under the path rule, since the
	 * class it is handed to would fetch it, and XML sources and results have their
	 * system id checked.
	 */
	private static final Map<String, ValueRule> ARGUMENT_RULES = Map.of(FILE_DESCRIPTOR, FILE_RULE, PATH_DESCRIPTOR,
			new ValueRule(SANDBOX, "sandboxedPathValue", PATH_DESCRIPTOR), URL_DESCRIPTOR,
			new ValueRule(SANDBOX, "sandboxedUrlValue", URL_DESCRIPTOR), INPUT_SOURCE_DESCRIPTOR, INPUT_SOURCE_RULE,
			SOURCE_DESCRIPTOR, SOURCE_RULE, "[" + SOURCE_DESCRIPTOR,
			new ValueRule(SANDBOX_XML, "sources", "[" + SOURCE_DESCRIPTOR), "Ljavax/xml/transform/Result;",
			new ValueRule(SANDBOX_XML, "result", "Ljavax/xml/transform/Result;"));

	/**
	 * The XML factory lookups, each with the sandbox method that hands out the
	 * JDK's own factory, hardened. A lookup that could pick another parser off the
	 * classpath is answered the same way.
	 */
	private static final Map<String, String> XML_FACTORY_LOOKUPS = Map.of("javax/xml/parsers/DocumentBuilderFactory",
			"documentBuilderFactory", "javax/xml/parsers/SAXParserFactory", "saxParserFactory",
			"javax/xml/transform/TransformerFactory", "transformerFactory", "javax/xml/validation/SchemaFactory",
			"schemaFactory", "javax/xml/stream/XMLInputFactory", "xmlInputFactory", "javax/xml/xpath/XPathFactory",
			"xpathFactory", "org/xml/sax/helpers/XMLReaderFactory", "xmlReader");

	private static final Set<String> XML_FACTORY_LOOKUP_METHODS = Set.of("newInstance", "newDefaultInstance",
			"newNSInstance", "newDefaultNSInstance", "newFactory", "newDefaultFactory", "createXMLReader");

	private static final Set<String> TRANSFORMER_FACTORY_USES = Set.of("newTransformer", "newTemplates",
			"getAssociatedStylesheet", "newTransformerHandler", "newTemplatesHandler", "newXMLFilter");

	/**
	 * The calls that put an XML factory, parser, reader or validator to use, by
	 * owner. The sandbox applies its XML settings to the object right before each
	 * one, so a setting the project changed has no effect.
	 */
	private static final Map<String, Set<String>> XML_USES = Map.ofEntries(
			Map.entry("javax/xml/parsers/DocumentBuilderFactory", Set.of("newDocumentBuilder")),
			Map.entry("javax/xml/parsers/SAXParserFactory", Set.of("newSAXParser")),
			Map.entry("javax/xml/parsers/SAXParser", Set.of("parse")),
			Map.entry("org/xml/sax/XMLReader", Set.of("parse")), Map.entry("org/xml/sax/XMLFilter", Set.of("parse")),
			Map.entry("org/xml/sax/helpers/XMLFilterImpl", Set.of("parse")),
			Map.entry("javax/xml/transform/TransformerFactory", TRANSFORMER_FACTORY_USES),
			Map.entry("javax/xml/transform/sax/SAXTransformerFactory", TRANSFORMER_FACTORY_USES),
			Map.entry("javax/xml/validation/SchemaFactory", Set.of("newSchema")),
			Map.entry("javax/xml/validation/Validator", Set.of("validate")),
			Map.entry("javax/xml/stream/XMLInputFactory", Set.of("createXMLStreamReader", "createXMLEventReader")),
			Map.entry("javax/xml/xpath/XPathFactory", Set.of("newXPath")));

	/**
	 * The type the sandbox method for an {@link #XML_USES} owner takes, where it is
	 * not the owner itself.
	 */
	private static final Map<String, String> XML_USE_TYPES = Map.of("javax/xml/transform/sax/SAXTransformerFactory",
			"javax/xml/transform/TransformerFactory", "org/xml/sax/XMLFilter", "org/xml/sax/XMLReader",
			"org/xml/sax/helpers/XMLFilterImpl", "org/xml/sax/XMLReader");

	private static final Set<String> XPATH_CLASSES = Set.of("javax/xml/xpath/XPath", "javax/xml/xpath/XPathExpression");

	/**
	 * Calls that take the address of an XML document as text or as a URL, or the
	 * address of a zip file to open as a file system as a URI, by owner, then
	 * method name and descriptor, then the position of the argument. The address
	 * has to be a local file, and follows the path rule.
	 */
	private static final Map<String, Map<String, Integer>> SYSTEM_ID_ARGUMENTS = Map.ofEntries(
			Map.entry("javax/xml/parsers/DocumentBuilder",
					Map.of("parse(Ljava/lang/String;)Lorg/w3c/dom/Document;", 0,
							"parse(Ljava/io/InputStream;Ljava/lang/String;)Lorg/w3c/dom/Document;", 1)),
			Map.entry("javax/xml/parsers/SAXParser",
					Map.of("parse(Ljava/lang/String;Lorg/xml/sax/HandlerBase;)V", 0,
							"parse(Ljava/lang/String;Lorg/xml/sax/helpers/DefaultHandler;)V", 0,
							"parse(Ljava/io/InputStream;Lorg/xml/sax/HandlerBase;Ljava/lang/String;)V", 2,
							"parse(Ljava/io/InputStream;Lorg/xml/sax/helpers/DefaultHandler;Ljava/lang/String;)V", 2)),
			Map.entry("org/xml/sax/XMLReader", Map.of("parse(Ljava/lang/String;)V", 0)),
			Map.entry("org/xml/sax/XMLFilter", Map.of("parse(Ljava/lang/String;)V", 0)),
			Map.entry("org/xml/sax/helpers/XMLFilterImpl", Map.of("parse(Ljava/lang/String;)V", 0)),
			Map.entry("org/xml/sax/Parser", Map.of("parse(Ljava/lang/String;)V", 0)),
			Map.entry("javax/xml/stream/XMLInputFactory", Map.of(
					"createXMLStreamReader(Ljava/lang/String;Ljava/io/InputStream;)Ljavax/xml/stream/XMLStreamReader;",
					0, "createXMLStreamReader(Ljava/lang/String;Ljava/io/Reader;)Ljavax/xml/stream/XMLStreamReader;", 0,
					"createXMLEventReader(Ljava/lang/String;Ljava/io/InputStream;)Ljavax/xml/stream/XMLEventReader;", 0,
					"createXMLEventReader(Ljava/lang/String;Ljava/io/Reader;)Ljavax/xml/stream/XMLEventReader;", 0)),
			Map.entry("javax/xml/validation/SchemaFactory",
					Map.of("newSchema(Ljava/net/URL;)Ljavax/xml/validation/Schema;", 0)),
			Map.entry("org/w3c/dom/ls/LSSerializer", Map.of("writeToURI(Lorg/w3c/dom/Node;Ljava/lang/String;)Z", 1)),
			Map.entry("org/w3c/dom/ls/LSOutput", Map.of("setSystemId(Ljava/lang/String;)V", 0)),
			Map.entry("java/nio/file/FileSystems", Map.of(
					"newFileSystem(Ljava/net/URI;Ljava/util/Map;)Ljava/nio/file/FileSystem;", 0,
					"newFileSystem(Ljava/net/URI;Ljava/util/Map;Ljava/lang/ClassLoader;)Ljava/nio/file/FileSystem;",
					0)));

	/**
	 * Name prefixes of the JDK classes outside {@code java.*}.
	 */
	private static final List<String> JDK_PREFIXES = List.of("javax/", "jdk/", "com/sun/", "sun/", "org/w3c/",
			"org/xml/");

	/**
	 * Classes whose File, Path and URL arguments are used to work out a path or an
	 * address, such as {@code Path.resolve(Path)} or {@code new URL(URL, String)},
	 * and are not opened. Those arguments are left as they are, and the path that
	 * results is checked where it is used.
	 */
	private static final Set<String> PATH_ARITHMETIC_CLASSES = Set.of("java/nio/file/Path", "java/nio/file/Paths", FILE,
			"java/net/URL");

	/**
	 * The File methods that read or change the file system. The file they are
	 * called on is put under the path rule first.
	 */
	private static final Set<String> FILE_IO_METHODS = Set.of("exists", "canRead", "canWrite", "canExecute",
			"isDirectory", "isFile", "isHidden", "lastModified", "length", "createNewFile", "delete", "deleteOnExit",
			"list", "listFiles", "mkdir", "mkdirs", "renameTo", "setLastModified", "setReadOnly", "setWritable",
			"setReadable", "setExecutable", "getTotalSpace", "getFreeSpace", "getUsableSpace", "getCanonicalFile");

	/**
	 * Calls that take a path as text, by owner, then method name, then the position
	 * of the path argument. The text is put under the path rule before the call.
	 * They are the JDK classes that open a file by name and the platform helpers
	 * that read or write a file for their caller, and the shared library methods
	 * that open a file by name, listed in their sandbox classes.
	 */
	private static final Map<String, Map<String, Integer>> PATH_TEXT_ARGUMENTS = withLibraryRules(
			Map.ofEntries(Map.entry("java/io/FileInputStream", Map.of("<init>", 0)),
					Map.entry("java/io/FileOutputStream", Map.of("<init>", 0)),
					Map.entry("java/io/FileReader", Map.of("<init>", 0)),
					Map.entry("java/io/FileWriter", Map.of("<init>", 0)),
					Map.entry("java/io/RandomAccessFile", Map.of("<init>", 0)),
					Map.entry("java/io/PrintWriter", Map.of("<init>", 0)),
					Map.entry("java/io/PrintStream", Map.of("<init>", 0)),
					Map.entry("java/util/Formatter", Map.of("<init>", 0)),
					Map.entry("java/util/zip/ZipFile", Map.of("<init>", 0)),
					Map.entry("java/util/jar/JarFile", Map.of("<init>", 0)),
					Map.entry("prerna/util/Utility",
							Map.of("writeResultToFile", 0, "writeResultToJson", 0, "writeWorkbook", 1,
									"folderHasAnyFiles", 0, "folderIsNotEmpty", 0, "getUniqueFilePath", 0)),
					Map.entry("prerna/util/unoserver/Unoserver", Map.of("convertToFile", 2))),
			List.of(SandboxedPoi.PATH_TEXT_ARGUMENTS, SandboxedPdfBox.PATH_TEXT_ARGUMENTS,
					SandboxedMail.PATH_TEXT_ARGUMENTS));

	/**
	 * Calls to the platform that read, write or send the files their caller names
	 * as text, by owner, then method name, then the positions of the paths. Each is
	 * one path or an array of them, and is put under the path rule before the call.
	 * A position is left alone in an overload that has another type there.
	 */
	private static final Map<String, Map<String, Set<Integer>>> PLATFORM_PATH_ARGUMENTS = Map.ofEntries(
			Map.entry("prerna/util/EmailUtility", Map.of("sendEmail", Set.of(8))),
			Map.entry("prerna/engine/impl/function/mail/engine/SMTPFunctionEngine", Map.of("sendEmail", Set.of(7))),
			Map.entry("prerna/engine/impl/vector/VectorDatabaseCSVWriter", Map.of("<init>", Set.of(0))),
			Map.entry("prerna/engine/impl/vector/metadata/VectorDatabaseMetadataCSVWriter",
					Map.of("<init>", Set.of(0))),
			Map.entry("prerna/engine/impl/model/message/MessageInputMedia",
					Map.of("fromFile", Set.of(3), "fromUrlOrFile", Set.of(2), "setRoomFolder", Set.of(0),
							"encodeFileToBase64", Set.of(0))),
			Map.entry("prerna/engine/impl/json/FlatXML",
					Map.of("loadProp", Set.of(0), "getData", Set.of(0), "flattenJsonFromFile", Set.of(0), "writeCSV",
							Set.of(1))),
			// the file an insight offers as a download
			Map.entry("prerna/om/InsightFile", Map.of("setFilePath", Set.of(0))),
			Map.entry("prerna/util/ChromeDriverUtility",
					Map.of("captureImage", Set.of(2), "captureImagePersistent", Set.of(3))),
			Map.entry("prerna/util/TCPChromeDriverUtility",
					Map.of("captureImage", Set.of(2), "captureImagePersistent", Set.of(3))),
			Map.entry("prerna/util/FileSystemUtil", Map.ofEntries(Map.entry("getAssetAsBase64", Set.of(0)),
					Map.entry("getAssetAsString", Set.of(0)), Map.entry("createNewAssetDirectory", Set.of(0)),
					Map.entry("createNewAssetFile", Set.of(0)), Map.entry("renameAsset", Set.of(0)),
					Map.entry("copyAsset", Set.of(0)), Map.entry("copyAssetBetweenRooms", Set.of(0, 2)),
					Map.entry("copyResolvedFile", Set.of(0, 1)), Map.entry("copyDirectory", Set.of(2)),
					Map.entry("saveAssetFiles", Set.of(0)), Map.entry("saveAssetFilesBase64", Set.of(0)),
					Map.entry("deleteAssetFiles", Set.of(0)), Map.entry("deleteFolderIfExists", Set.of(0)),
					Map.entry("deleteFileIfExists", Set.of(0)), Map.entry("prepareAssetForDownload", Set.of(0, 2)),
					Map.entry("browseFileSystem", Set.of(1)), Map.entry("search", Set.of(1)))),
			Map.entry("prerna/util/ZipUtils",
					Map.of("zipFolder", Set.of(0, 1), "zipObjectToFile", Set.of(2), "unzip", Set.of(0, 1),
							"unzipNested", Set.of(0, 1), "compressGzipFile", Set.of(0, 1))),
			Map.entry("prerna/util/gson/GsonUtility", Map.of("readJsonFileToObject", Set.of(0))),
			Map.entry("prerna/util/UploadUtilities", Map.of("getHelper", Set.of(0))),
			// the folder of the repository
			Map.entry("prerna/util/git/GitRepoUtils",
					Map.ofEntries(Map.entry("getFile", Set.of(2)), Map.entry("getBinary", Set.of(2)),
							Map.entry("addRemote", Set.of(0)), Map.entry("pullFromRemote", Set.of(0)),
							Map.entry("pushToRemote", Set.of(0)), Map.entry("resetToRemote", Set.of(0)),
							Map.entry("getCurrentBranch", Set.of(0)), Map.entry("listConfigRemotes", Set.of(0)),
							Map.entry("getConfigRemoteURL", Set.of(0)), Map.entry("findCommit", Set.of(0)),
							Map.entry("listCommits", Set.of(0)), Map.entry("getCommits", Set.of(0)),
							Map.entry("addAllFiles", Set.of(0)), Map.entry("addSpecificFiles", Set.of(0)),
							Map.entry("commitAddedFiles", Set.of(0)), Map.entry("addAllChangesAndCommit", Set.of(0)),
							Map.entry("init", Set.of(0)), Map.entry("addGitIgnore", Set.of(0)))),
			Map.entry("prerna/util/git/GitPushUtils", Map.of("push", Set.of(0), "pull", Set.of(0), "clone", Set.of(0))),
			Map.entry("prerna/util/git/GitFetchUtils", Map.of("cloneApp", Set.of(1))),
			Map.entry("prerna/util/git/GitMergeHelper", Map.of("merge", Set.of(0), "abortMerge", Set.of(0))),
			Map.entry("prerna/util/git/GitDestroyer", Map.of("removeSpecificFiles", Set.of(0))),
			Map.entry("prerna/util/git/gitlab/GitlabUtility",
					Map.of("pullJobArtifact", Set.of(6), "pullLastSuccessfulJobArtifact", Set.of(7))),
			// the folder to list, and the one above it that the listed paths start from
			Map.entry("prerna/util/git/GitAssetUtils",
					Map.of("browse", Set.of(0), "getAssetMetadata", Set.of(0, 1), "listAssetMetadata", Set.of(0, 2))),
			Map.entry("prerna/reactor/export/pdf/PDFUtility",
					Map.of("createDocument", Set.of(0), "createSignatureBlock", Set.of(0), "createSignatureLabel",
							Set.of(0), "pdfContainsImages", Set.of(0))),
			Map.entry("prerna/reactor/agent/mcp/MCPUtility",
					Map.of("readJsonFile", Set.of(0), "readMcpJson", Set.of(0), "getNode", Set.of(0))),
			Map.entry("prerna/poi/main/helper/CSVFileHelper", Map.of("parse", Set.of(0))),
			Map.entry("prerna/poi/main/helper/XLFileHelper", Map.of("parse", Set.of(0))),
			Map.entry("prerna/poi/main/helper/ParquetFileHelper",
					Map.of("parse", Set.of(0), "getHeadersAndDataTypes", Set.of(0))),
			Map.entry("prerna/poi/main/helper/excel/ExcelWorkbookFileHelper", Map.of("parse", Set.of(0))),
			Map.entry("prerna/poi/main/helper/excel/ExcelWorkbookFilePreProcessor", Map.of("parse", Set.of(0))),
			Map.entry("prerna/poi/main/helper/excel/ExcelUtility",
					Map.of("encrypt", Set.of(1), "writeToFile", Set.of(1))),
			Map.entry("prerna/io/connector/google/drive/GoogleDriveHelper",
					Map.of("uploadFile", Set.of(2), "downloadFile", Set.of(2))),
			Map.entry("prerna/io/connector/ms/onedrive/MicrosoftOneDriveHelper",
					Map.of("uploadFile", Set.of(5), "downloadFile", Set.of(5))),
			Map.entry("prerna/io/connector/ms/teams/MicrosoftTeamsHelper",
					Map.of("uploadFile", Set.of(5), "downloadFile", Set.of(5))),
			Map.entry("prerna/io/connector/ms/outlook/MicrosoftOutlookMailHelper",
					Map.of("fileAttachments", Set.of(0), "buildMessage", Set.of(8))),
			Map.entry("prerna/io/connector/jira/JiraHelper", Map.of("addAttachment", Set.of(3))));

	/**
	 * The package of the engines and their interfaces, as an internal name prefix.
	 */
	private static final String ENGINE_PACKAGE = "prerna/engine/";

	/**
	 * The engine methods that take the path of a file on the server, or a list of
	 * them, by method name, with the position of the path. Each holds for every
	 * class of {@link #ENGINE_PACKAGE}, since an engine is called through its
	 * interface, a base class or its own class. A position is left alone in an
	 * overload that has another type there. An engine may name the file to the
	 * user's Python or R process, so the path follows
	 * {@link SandboxedJavaExecution#sandboxedSharedPath(String)}.
	 */
	private static final Map<String, Integer> ENGINE_PATH_ARGUMENTS = Map.ofEntries(Map.entry("syncLocalToStorage", 0),
			Map.entry("syncLocalToStorageWithConfig", 0), Map.entry("copyToStorage", 0),
			Map.entry("copyToStorageWithConfig", 0), Map.entry("syncStorageToLocal", 1),
			Map.entry("syncStorageToLocalRequireAllFiles", 1), Map.entry("syncStorageToLocalWithConfig", 1),
			Map.entry("copyToLocal", 1), Map.entry("copyToLocalRequireAllFiles", 1),
			Map.entry("copyToLocalWithConfig", 1), Map.entry("setRCloneConfigFolder", 0), Map.entry("addDocument", 0),
			Map.entry("addEmbeddings", 0), Map.entry("addEmbeddingFiles", 0), Map.entry("processDocument", 0),
			Map.entry("convertFilesToCSV", 0), Map.entry("uploadRequirementsFile", 0), Map.entry("open", 0),
			Map.entry("setSmssFilePath", 0), Map.entry("setOwlFilePath", 0), Map.entry("setFilePath", 0));

	/**
	 * The package of the query structures, as an internal name prefix. The ones
	 * that read a file take its path with {@code setFilePath}, and a frame reads it
	 * in the user's Python or R process.
	 */
	private static final String QUERY_STRUCT_PACKAGE = "prerna/query/querystruct/";

	/**
	 * The package of the connection pool, as an internal name prefix.
	 */
	private static final String HIKARI_PACKAGE = "com/zaxxer/hikari/";

	/**
	 * The packages with the calls that open a JDBC URL with the platform's drivers,
	 * as internal name prefixes: the query helpers, the relational engines and the
	 * connection pool.
	 */
	private static final List<String> JDBC_PACKAGES = List.of(QUERY_UTIL_PACKAGE, "prerna/engine/impl/rdbms/",
			HIKARI_PACKAGE);

	/**
	 * The methods of {@link #JDBC_PACKAGES} that take a JDBC URL to connect to, by
	 * method name, with the position of the URL. The file an H2 or SQLite URL names
	 * follows {@link SandboxedJavaExecution#sandboxedJdbcUrl(String)}.
	 */
	private static final Map<String, Integer> JDBC_URL_ARGUMENTS = Map.of("makeConnection", 1, "getDataSourceFromPool",
			1, "setJdbcUrl", 0);

	/**
	 * Every method name in {@link #PATH_TEXT_ARGUMENTS} and
	 * {@link #PLATFORM_PATH_ARGUMENTS}, so a call by any other name needs no look
	 * at the superclasses of the class it names.
	 */
	private static final Set<String> PATH_METHOD_NAMES = pathMethodNames();

	/**
	 * The positions of the paths a call takes as text, as {@code owner.name},
	 * worked out once per call.
	 */
	private static final Map<String, Set<Integer>> PATH_POSITIONS = new ConcurrentHashMap<>();

	/**
	 * The methods that take a file and that a project class inherits when it
	 * extends a platform class, by the internal name of the platform class, worked
	 * out once per class.
	 */
	private static final Map<String, List<InheritedMethod>> INHERITED_FILE_METHODS = new ConcurrentHashMap<>();

	/**
	 * The two forms of {@code loadClass}, as name and descriptor. A custom loader
	 * supplies its classes through {@code findClass} and cannot override these.
	 */
	private static final Set<String> LOAD_CLASS_METHODS = Set.of("loadClass(Ljava/lang/String;)Ljava/lang/Class;",
			"loadClass(Ljava/lang/String;Z)Ljava/lang/Class;");

	/**
	 * The descriptors of the {@code defineClass} methods of the JDK loader classes.
	 */
	private static final Set<String> DEFINE_CLASS_DESCRIPTORS = Set.of("(Ljava/lang/String;[BII)Ljava/lang/Class;",
			"([BII)Ljava/lang/Class;", "(Ljava/lang/String;[BIILjava/security/ProtectionDomain;)Ljava/lang/Class;",
			"(Ljava/lang/String;Ljava/nio/ByteBuffer;Ljava/security/ProtectionDomain;)Ljava/lang/Class;",
			"(Ljava/lang/String;[BIILjava/security/CodeSource;)Ljava/lang/Class;",
			"(Ljava/lang/String;Ljava/nio/ByteBuffer;Ljava/security/CodeSource;)Ljava/lang/Class;");

	/**
	 * The methods the sandbox rewrites or blocks, by owner, along with the ones in
	 * {@link #BLOCKED_CALLS}. A method reference to one of them runs through a
	 * method that makes the call under the sandbox's rules, and a class with a
	 * method handle constant to one is refused.
	 */
	private static final Map<String, Set<String>> SANDBOXED_MEMBERS = Map.ofEntries(
			Map.entry("java/lang/System",
					Set.of("exit", "getenv", "getProperty", "getProperties", "setProperty", "clearProperty",
							"setProperties")),
			Map.entry("java/lang/Runtime", Set.of("halt", "exec")),
			Map.entry("java/lang/Class", Set.of("forName", "getClassLoader", "newInstance")),
			Map.entry("java/lang/ClassLoader",
					Set.of("getSystemClassLoader", "getPlatformClassLoader", "getParent", "loadClass", "defineClass",
							"findSystemClass")),
			Map.entry("java/security/SecureClassLoader", Set.of("getParent", "loadClass", "defineClass")),
			Map.entry("java/net/URLClassLoader",
					Set.of("<init>", "newInstance", "getParent", "loadClass", "defineClass")),
			Map.entry("java/lang/Thread", Set.of("getAllStackTraces")),
			Map.entry("java/nio/file/Files", Set.of("createSymbolicLink")),
			Map.entry("java/nio/channels/FileChannel", Set.of("open")),
			Map.entry("java/net/URL", Set.of("openStream", "openConnection")),
			Map.entry("java/nio/file/Paths", Set.of("get")), Map.entry("java/nio/file/Path", Set.of("of")),
			Map.entry("java/io/File",
					Set.of("<init>", "getParentFile", "getParent", "getAbsolutePath", "getCanonicalPath", "toPath")),
			Map.entry("java/io/FileInputStream", Set.of("<init>")),
			Map.entry("java/io/FileOutputStream", Set.of("<init>")),
			Map.entry("prerna/util/Utility", Set.of("getDIHelperProperty", "loadProperties")));

	private String folder = null;

	private final String projectId;

	private final List<String> approvedPackages = approvedLibraryPackages();

	/**
	 * A method a project class inherits from a platform class.
	 *
	 * @param access     its access flags
	 * @param name       the method
	 * @param descriptor the method's descriptor
	 */
	private record InheritedMethod(int access, String name, String descriptor) {
	}

	/**
	 * Constructs a new SemossClassLoader with a specified parent class loader.
	 *
	 * @param parent The parent class loader.
	 */
	public SemossClassLoader(ClassLoader parent) {
		this(parent, (String) null);
	}

	/**
	 * Constructs the loader for the custom classes of one project.
	 *
	 * @param parent    the parent class loader
	 * @param projectId the id of the project whose classes this loader loads, or
	 *                  null when the classes belong to no project
	 */
	public SemossClassLoader(ClassLoader parent, String projectId) {
		super(parent);
		this.projectId = projectId;
	}

	/**
	 * Constructs a new SemossClassLoader and registers additional system properties
	 * that reactor code loaded by this instance is permitted to read.
	 *
	 * <p>
	 * Map semantics - for each entry:
	 * <ul>
	 * <li>Non-null value: reactor always receives this value for the key (platform
	 * override, decoupled from the real system property).</li>
	 * <li>Null value: the real {@code System.getProperty(key)} value is returned
	 * (allow-list the key, expose its actual value).</li>
	 * </ul>
	 *
	 * @param parent               the parent class loader
	 * @param additionalProperties extra properties to expose to reactor code;
	 *                             {@code null} is treated as an empty map
	 */
	public SemossClassLoader(ClassLoader parent, Map<String, String> additionalProperties) {
		super(parent);
		this.projectId = null;
		SandboxedJavaExecution.addPlatformProperties(additionalProperties);
	}

	/**
	 * The project whose custom classes this loader loads.
	 *
	 * @return the project id, or null when the classes belong to no project
	 */
	String getProjectId() {
		return this.projectId;
	}

	/**
	 * Sets the base folder from which to load .class files.
	 * 
	 * @param folder The absolute path to the directory containing the compiled
	 *               classes.
	 */
	public void setFolder(String folder) {
		this.folder = folder;
	}

	/**
	 * Loads a class from its .class file in the project folder and applies the
	 * sandbox to it. Called for a class the platform's class path does not have.
	 *
	 * @param name the fully qualified name of the class to load
	 * @return the class, or null when its file is missing or cannot be read, which
	 *         is logged
	 * @throws ClassNotFoundException if the sandbox refuses the class, or the class
	 *                                was compiled for a Java version the rewrite
	 *                                does not know
	 */
	private Class<?> getClass(String name) throws ClassNotFoundException {
		// A class name such as custom.reactors.MyReactor is the file
		// custom/reactors/MyReactor.class in the folder
		String file = name.replace('.', File.separatorChar) + ".class";
		byte[] b = null;
		try {
			b = loadClassData(file);
			if (b != null) {
				b = applyBytecodeTransformations(b);
				Class<?> c = defineClass(name, b, 0, b.length);
				resolveClass(c);
				return c;
			}
		} catch (IOException e) {
			classLogger.error("Failed to read class file for '{}' from folder '{}'", name, folder, e);
		} catch (SecurityException e) {
			throw new ClassNotFoundException("Class '" + name + "' blocked by sandbox: " + e.getMessage(), e);
		} catch (IllegalArgumentException e) {
			// ASM throws this when the class file was compiled with a newer Java version
			// than the ASM library supports ("Unsupported class file major version N").
			// Only rewritten bytecode is defined, so such a class is refused
			throw new ClassNotFoundException(
					"Class '" + name + "' cannot be sandbox-transformed (unsupported class file version"
							+ " - upgrade asm-commons in pom.xml): " + e.getMessage(),
					e);
		}
		return null;
	}

	/**
	 * True for a class project reactor code can never use. The name alone decides:
	 * <ul>
	 * <li>the platform classes in {@link #BLOCKED_PLATFORM_CLASSES}, the platform
	 * packages in {@link #BLOCKED_PLATFORM_PACKAGES}, and every platform class that
	 * requires an admin ({@link #requiresAdmin(String)})</li>
	 * <li>the JDK packages in {@link #BLOCKED_JDK_PACKAGES} and the JDK classes in
	 * {@link #BLOCKED_JDK_CLASSES}</li>
	 * <li>the library classes in {@link #BLOCKED_LIBRARY_CLASSES}, and the Jackson
	 * classes {@link SandboxedJackson#isBlocked(String)} names</li>
	 * <li>the JDK classes for reflection, processes, script engines, sockets,
	 * threads, object deserialization and JVM diagnostics, which are checked one by
	 * one below</li>
	 * </ul>
	 * A class listed by its full name in one of the tables is blocked with its
	 * nested classes.
	 *
	 * @param name fully-qualified class name
	 * @return true if this class must not be loaded by project reactor code
	 */
	static boolean isReflectionApiBlocked(String name) {
		for (String blocked : BLOCKED_PLATFORM_CLASSES) {
			if (name.equals(blocked) || name.startsWith(blocked + "$")) {
				return true;
			}
		}
		for (String blocked : BLOCKED_PLATFORM_PACKAGES) {
			if (name.startsWith(blocked)) {
				return true;
			}
		}
		if (requiresAdmin(name)) {
			return true;
		}
		for (String blocked : BLOCKED_JDK_PACKAGES) {
			if (name.startsWith(blocked)) {
				return true;
			}
		}
		for (String blocked : BLOCKED_JDK_CLASSES) {
			if (name.equals(blocked) || name.startsWith(blocked + "$")) {
				return true;
			}
		}
		for (String blocked : BLOCKED_LIBRARY_CLASSES) {
			if (name.equals(blocked) || name.startsWith(blocked + "$")) {
				return true;
			}
		}
		if (SandboxedJackson.isBlocked(name)) {
			return true;
		}
		// Reflection and direct field access
		if (name.startsWith("java.lang.reflect.")) {
			return true;
		}
		if (name.equals("java.lang.invoke.MethodHandles")) {
			return true;
		}
		if (name.equals("java.lang.invoke.MethodHandles$Lookup")) {
			return true;
		}
		if (name.equals("sun.misc.Unsafe")) {
			return true;
		}
		if (name.equals("jdk.internal.misc.Unsafe")) {
			return true;
		}

		// Process execution
		if (name.equals("java.lang.ProcessBuilder")) {
			return true;
		}

		// Script engines
		if (name.startsWith("javax.script.")) {
			return true;
		}
		if (name.startsWith("jdk.nashorn.")) {
			return true;
		}
		if (name.startsWith("org.codehaus.groovy.")) {
			return true;
		}

		// Sockets and socket channels; HTTP calls go through HttpHelperUtility
		if (name.equals("java.net.Socket")) {
			return true;
		}
		if (name.equals("java.net.ServerSocket")) {
			return true;
		}
		if (name.equals("java.net.DatagramSocket")) {
			return true;
		}
		if (name.equals("java.net.MulticastSocket")) {
			return true;
		}
		if (name.startsWith("java.nio.channels.SocketChannel")) {
			return true;
		}
		if (name.startsWith("java.nio.channels.ServerSocketChannel")) {
			return true;
		}
		if (name.startsWith("java.nio.channels.DatagramChannel")) {
			return true;
		}

		// Threads and thread pools; work on other threads goes through SignedInTasks
		if (name.equals("java.lang.Thread")) {
			return true;
		}
		if (name.startsWith("java.util.concurrent.ThreadPoolExecutor")) {
			return true;
		}
		if (name.startsWith("java.util.concurrent.ScheduledThreadPoolExecutor")) {
			return true;
		}
		if (name.startsWith("java.util.concurrent.ForkJoinPool")) {
			return true;
		}

		// Java object deserialization
		if (name.equals("java.io.ObjectInputStream")) {
			return true;
		}

		// JVM diagnostics
		if (name.startsWith("java.lang.management.")) {
			return true;
		}

		return false;
	}

	/**
	 * True for a loader that applies the sandbox to the classes it loads.
	 *
	 * @param loader a class loader, or null
	 * @return true if the loader is one of the sandbox loaders
	 */
	static boolean isSandboxLoader(ClassLoader loader) {
		return loader instanceof SemossClassLoader || loader instanceof SemossProjectJarClassLoader
				|| loader instanceof SemossJarClassLoader || loader instanceof SandboxedClassLoader;
	}

	/**
	 * The class file a project's own loader asked to define, rewritten by the
	 * sandbox.
	 *
	 * @param classBytes the array holding the class file
	 * @param offset     where the class file starts
	 * @param length     how long the class file is
	 * @return the sandboxed class file
	 * @throws SecurityException if the class is in a {@code prerna.*} package or
	 *                           the sandbox refuses it
	 */
	static byte[] sandboxedDefinition(byte[] classBytes, int offset, int length) {
		byte[] original = Arrays.copyOfRange(classBytes, offset, offset + length);
		String internalName = new ClassReader(original).getClassName();
		if (internalName.startsWith("prerna/")) {
			throw new SecurityException("Classes in 'prerna.*' packages cannot be defined in project reactors: "
					+ internalName.replace('/', '.'));
		}
		return applyBytecodeTransformations(original);
	}

	/**
	 * The class file a project's own loader asked to define, rewritten by the
	 * sandbox.
	 *
	 * @param classBytes the buffer holding the class file
	 * @return the sandboxed class file
	 * @throws SecurityException if the class is in a {@code prerna.*} package or
	 *                           the sandbox refuses it
	 */
	static byte[] sandboxedDefinition(ByteBuffer classBytes) {
		byte[] original = new byte[classBytes.remaining()];
		classBytes.get(original);
		return sandboxedDefinition(original, 0, original.length);
	}

	/**
	 * True for a platform class that requires an admin: by convention its name
	 * starts with {@code Admin}, such as the admin reactors and the admin
	 * endpoints, plus SecurityAdminUtils. Project reactor code can never use one,
	 * and an admin has more than their own permissions on an engine only while one
	 * is acting.
	 *
	 * @param name fully-qualified class name
	 * @return true if only an admin may use the class
	 */
	public static boolean requiresAdmin(String name) {
		if (!name.startsWith(PLATFORM_PACKAGE)) {
			return false;
		}
		if (name.equals(ADMIN_UTILS_CLASS) || name.startsWith(ADMIN_UTILS_CLASS + "$")) {
			return true;
		}
		// The class name after the package starts with Admin, which for a nested
		// class is the outer class's name
		return name.startsWith(ADMIN_CLASS_PREFIX, name.lastIndexOf('.') + 1);
	}

	/**
	 * The library packages an admin approved for sharing with project reactor code,
	 * on top of the built-in list: the comma separated package names in the RDF_Map
	 * setting {@link Constants#PROJECT_REACTOR_SHARED_PACKAGES}.
	 *
	 * @return the approved packages as name prefixes
	 */
	static List<String> approvedLibraryPackages() {
		String setting = Utility.getDIHelperProperty(Constants.PROJECT_REACTOR_SHARED_PACKAGES);
		if (setting == null || setting.isBlank()) {
			return List.of();
		}
		List<String> packages = new ArrayList<>();
		for (String entry : setting.split(",")) {
			String packageName = entry.trim();
			if (!packageName.isEmpty()) {
				// The trailing dot makes the entry match the package and the ones below it,
				// not another package whose name starts with the same text
				packages.add(packageName.endsWith(".") ? packageName : packageName + ".");
			}
		}
		return List.copyOf(packages);
	}

	/**
	 * True when a call is refused: the class it names, or a superclass of that
	 * class on the platform's side, is an owner in {@link #BLOCKED_CALLS} that
	 * refuses the method. A call named through a subclass, such as
	 * {@code SimpleTimeZone.setDefault}, is refused like one named through the
	 * class that declares the method.
	 *
	 * @param owner the internal name of the class the call names
	 * @param name  the method
	 * @return true if the call is refused
	 */
	static boolean isBlockedCall(String owner, String name) {
		if (!BLOCKED_CALL_NAMES.contains(name)) {
			return false;
		}
		Set<String> declared = BLOCKED_CALLS.get(owner);
		if (declared != null && declared.contains(name)) {
			return true;
		}
		// Otherwise a superclass of the named class may refuse the method, which is
		// looked up once per call and kept
		return INHERITED_BLOCKED_CALLS.computeIfAbsent(owner + "." + name, call -> {
			for (String ancestor : platformSuperclasses(owner)) {
				Set<String> refused = BLOCKED_CALLS.get(ancestor);
				if (refused != null && refused.contains(name)) {
					return true;
				}
			}
			return false;
		});
	}

	/**
	 * True when a class is an owner in {@link #BLOCKED_CALLS} or inherits from one
	 * on the platform's side. A project class cannot extend it, since the class
	 * would hand the refused methods on.
	 *
	 * @param internalName the internal name of the class
	 * @return true if the class has refused calls of its own or inherited
	 */
	static boolean inheritsBlockedCalls(String internalName) {
		if (BLOCKED_CALLS.containsKey(internalName)) {
			return true;
		}
		return INHERITS_BLOCKED_CALLS.computeIfAbsent(internalName,
				type -> platformSuperclasses(type).stream().anyMatch(BLOCKED_CALLS::containsKey));
	}

	/**
	 * Every method name with a path position in {@link #PATH_TEXT_ARGUMENTS} or
	 * {@link #PLATFORM_PATH_ARGUMENTS}.
	 *
	 * @return the method names
	 */
	private static Set<String> pathMethodNames() {
		Set<String> names = new HashSet<>();
		PATH_TEXT_ARGUMENTS.values().forEach(methods -> names.addAll(methods.keySet()));
		PLATFORM_PATH_ARGUMENTS.values().forEach(methods -> names.addAll(methods.keySet()));
		return Set.copyOf(names);
	}

	/**
	 * The positions of the paths a call takes as text, looked up on the class the
	 * call names and then on its superclasses on the platform's side. A constructor
	 * is only looked up on its own class, since it is not inherited.
	 *
	 * @param owner the internal name of the class the call names
	 * @param name  the method
	 * @return the positions, empty when the call takes no path as text
	 */
	private static Set<Integer> pathPositions(String owner, String name) {
		if (!PATH_METHOD_NAMES.contains(name)) {
			return Set.of();
		}
		Set<Integer> own = listedPathPositions(owner, name);
		if (!own.isEmpty() || "<init>".equals(name)) {
			return own;
		}
		return PATH_POSITIONS.computeIfAbsent(owner + "." + name, call -> {
			for (String ancestor : platformSuperclasses(owner)) {
				Set<Integer> inherited = listedPathPositions(ancestor, name);
				if (!inherited.isEmpty()) {
					return inherited;
				}
			}
			return Set.of();
		});
	}

	/**
	 * The positions {@link #PATH_TEXT_ARGUMENTS} and
	 * {@link #PLATFORM_PATH_ARGUMENTS} list for one class's method.
	 *
	 * @param owner the internal name of the class
	 * @param name  the method
	 * @return the positions, empty when neither lists the method
	 */
	private static Set<Integer> listedPathPositions(String owner, String name) {
		Integer position = PATH_TEXT_ARGUMENTS.getOrDefault(owner, Map.of()).get(name);
		if (position != null) {
			return Set.of(position);
		}
		return PLATFORM_PATH_ARGUMENTS.getOrDefault(owner, Map.of()).getOrDefault(name, Set.of());
	}

	/**
	 * The position of the path a call takes when the platform may name that file to
	 * the user's Python or R process: an engine method in
	 * {@link #ENGINE_PATH_ARGUMENTS}, or {@code setFilePath} on a query structure.
	 *
	 * @param owner the internal name of the class the call names
	 * @param name  the method
	 * @return the position, or -1 when the call is no such call
	 */
	private static int sharedPathPosition(String owner, String name) {
		if (owner.startsWith(ENGINE_PACKAGE)) {
			return ENGINE_PATH_ARGUMENTS.getOrDefault(name, -1);
		}
		return owner.startsWith(QUERY_STRUCT_PACKAGE) && "setFilePath".equals(name) ? 0 : -1;
	}

	/**
	 * The position of the JDBC URL a call connects to, see
	 * {@link #JDBC_URL_ARGUMENTS}.
	 *
	 * @param owner the internal name of the class the call names
	 * @param name  the method
	 * @return the position, or -1 when the call is no such call
	 */
	private static int jdbcUrlPosition(String owner, String name) {
		return JDBC_PACKAGES.stream().anyMatch(owner::startsWith) ? JDBC_URL_ARGUMENTS.getOrDefault(name, -1) : -1;
	}

	/**
	 * The rule for an argument that is a path as text, an array of them, a list of
	 * paths or files, a JDBC URL, or the name of a setting for its driver.
	 *
	 * @param owner    the internal name of the class the call names
	 * @param name     the method
	 * @param position the position of the argument
	 * @param type     the argument's descriptor
	 * @return the rule, or null when the argument is no such path
	 */
	private static ValueRule pathTextRule(String owner, String name, int position, String type) {
		boolean text = STRING_DESCRIPTOR.equals(type);
		if (!text && !PATH_TEXTS_RULE.type().equals(type) && !LIST_DESCRIPTOR.equals(type)) {
			return null;
		}
		if (text && position == jdbcUrlPosition(owner, name)) {
			return JDBC_URL_RULE;
		}
		if (text && position == 0 && "addDataSourceProperty".equals(name) && owner.startsWith(HIKARI_PACKAGE)) {
			return DRIVER_SETTING_RULE;
		}
		if (position == sharedPathPosition(owner, name)) {
			return text ? SHARED_PATH_RULE : LIST_DESCRIPTOR.equals(type) ? SHARED_PATHS_RULE : null;
		}
		if (LIST_DESCRIPTOR.equals(type) || !pathPositions(owner, name).contains(position)) {
			return null;
		}
		return text ? PATH_TEXT_RULE : PATH_TEXTS_RULE;
	}

	/**
	 * True when a call hands over a file, whether as text or as a value
	 * {@link #ARGUMENT_RULES} lists.
	 *
	 * @param owner      the internal name of the class the call names
	 * @param name       the method
	 * @param descriptor the method's descriptor
	 * @return true if an argument of the call has a rule
	 */
	private static boolean takesAFile(String owner, String name, String descriptor) {
		Type[] arguments = Type.getArgumentTypes(descriptor);
		for (int i = 0; i < arguments.length; i++) {
			String type = arguments[i].getDescriptor();
			if (ARGUMENT_RULES.containsKey(type) || pathTextRule(owner, name, i, type) != null) {
				return true;
			}
		}
		return false;
	}

	/**
	 * The methods that take a file and that a project class inherits when it
	 * extends a platform class. An abstract method is left out, since it has no
	 * platform code.
	 *
	 * @param superName the internal name of the platform class
	 * @return the methods, nearest declaration first
	 */
	private static List<InheritedMethod> inheritedFileMethods(String superName) {
		return INHERITED_FILE_METHODS.computeIfAbsent(superName, parent -> {
			Map<String, InheritedMethod> methods = new LinkedHashMap<>();
			try {
				Class<?> type = Class.forName(parent.replace('/', '.'), false,
						SemossClassLoader.class.getClassLoader());
				for (; type != null; type = type.getSuperclass()) {
					for (Method method : type.getDeclaredMethods()) {
						int access = method.getModifiers();
						String descriptor = Type.getMethodDescriptor(method);
						// A bridge is left out: it calls the method it stands for on the same object
						if ((access & (Modifier.PUBLIC | Modifier.PROTECTED)) != 0 && !method.isSynthetic()
								&& takesAFile(parent, method.getName(), descriptor)) {
							methods.putIfAbsent(method.getName() + descriptor,
									new InheritedMethod(access, method.getName(), descriptor));
						}
					}
				}
			} catch (ClassNotFoundException | LinkageError e) {
				classLogger.debug("No platform class {} to look up inherited file methods on", parent, e);
			}
			return methods.values().stream().filter(method -> !Modifier.isAbstract(method.access())).toList();
		});
	}

	/**
	 * The JSON mapper class a class is or extends: Gson, or the Jackson 2 or
	 * Jackson 3 mapper.
	 *
	 * @param internalName the internal name of the class a call names, or null
	 * @return the internal name of the mapper class, or null for a class that is no
	 *         mapper
	 */
	static String jsonMapperBase(String internalName) {
		if (internalName == null) {
			return null;
		}
		// Only a Gson or Jackson class can be a mapper, so any other class skips the
		// superclass lookup
		boolean candidate = false;
		for (String mapperPackage : JSON_MAPPER_PACKAGES) {
			candidate = candidate || internalName.startsWith(mapperPackage);
		}
		if (!candidate) {
			return null;
		}
		String base = JSON_MAPPER_BASES.computeIfAbsent(internalName, type -> {
			if (JSON_MAPPER_GUARDS.containsKey(type)) {
				return type;
			}
			for (String ancestor : platformSuperclasses(type)) {
				if (JSON_MAPPER_GUARDS.containsKey(ancestor)) {
					return ancestor;
				}
			}
			// A ConcurrentHashMap holds no null, so the empty text records a class that
			// is no mapper
			return "";
		});
		return base.isEmpty() ? null : base;
	}

	/**
	 * The parser or generator class of {@link SandboxedJackson#CODEC_USES} a call
	 * reads or writes an object through.
	 *
	 * @param owner the internal name of the class the call names
	 * @param name  the method
	 * @return the internal name of the parser or generator class, or null when the
	 *         call is no such call
	 */
	static String jsonCodecUser(String owner, String name) {
		if (!owner.startsWith("com/fasterxml/jackson/")) {
			return null;
		}
		for (Map.Entry<String, Set<String>> use : SandboxedJackson.CODEC_USES.entrySet()) {
			if (use.getValue().contains(name)
					&& (use.getKey().equals(owner) || platformSuperclasses(owner).contains(use.getKey()))) {
				return use.getKey();
			}
		}
		return null;
	}

	/**
	 * True for a platform class that works on a system database directly.
	 *
	 * @param internalName the internal name of a class
	 * @return true if project reactor code cannot call its static methods or extend
	 *         it
	 */
	static boolean isSystemDatabaseClass(String internalName) {
		int nested = internalName.indexOf('$');
		String outer = nested < 0 ? internalName : internalName.substring(0, nested);
		if (SYSTEM_DATABASE_CLASSES.contains(outer)) {
			return true;
		}
		for (String systemPackage : SYSTEM_DATABASE_PACKAGES) {
			if (internalName.startsWith(systemPackage)) {
				return true;
			}
		}
		return false;
	}

	/**
	 * True for a static call project reactor code cannot make: a method of a class
	 * that works on a system database directly. The security utilities still answer
	 * the questions whose names start with one of
	 * {@link #ACCESS_QUESTION_PREFIXES}, which are deprecated in custom reactors.
	 *
	 * @param owner the internal name of the class the call names
	 * @param name  the static method
	 * @return true if the call is refused
	 */
	static boolean isRefusedSystemDatabaseCall(String owner, String name) {
		return isSystemDatabaseClass(owner) && !isAccessQuestion(owner, name);
	}

	/**
	 * True for a security utility method that answers a question and changes
	 * nothing, by its name.
	 *
	 * @param owner the internal name of the class the call names
	 * @param name  the method
	 * @return true if the method is one of the security questions
	 */
	private static boolean isAccessQuestion(String owner, String name) {
		if (!isSecurityUtility(owner)) {
			return false;
		}
		for (String question : ACCESS_QUESTION_PREFIXES) {
			if (name.startsWith(question)) {
				return true;
			}
		}
		return false;
	}

	/**
	 * One line the compile output adds about a call in a project class.
	 *
	 * @param source  the source file of the class, as a path from the package root,
	 *                such as {@code custom/reactors/CheckReactor.java}
	 * @param line    the line of the call, or 0 when the class has no line numbers
	 * @param refused true when the call throws when it runs, false when it is
	 *                deprecated
	 * @param message what the call does in a custom reactor and what to call
	 *                instead
	 */
	record CompileNotice(String source, int line, boolean refused, String message) {
	}

	/**
	 * What the compile output says about a compiled project class: each direct call
	 * it makes to a security question, which is deprecated in custom reactors, and
	 * each static call to a class that works on a system database, which throws
	 * when it runs. A notice names the {@link prerna.auth.CustomReactorSecurity}
	 * method to call instead when there is one.
	 *
	 * @param classBytes a compiled project class
	 * @return the notices, in the order of the calls
	 */
	static List<CompileNotice> compileNotices(byte[] classBytes) {
		ClassReader reader = new ClassReader(classBytes);
		String className = reader.getClassName();
		// Until the class names its source file, the source is taken to be the outer
		// class's file in the class's package
		int packageEnd = className.lastIndexOf('/') + 1;
		String packagePath = className.substring(0, packageEnd);
		int nested = className.indexOf('$', packageEnd);
		String defaultSource = (nested < 0 ? className : className.substring(0, nested)) + ".java";
		List<CompileNotice> notices = new ArrayList<>();
		reader.accept(new ClassVisitor(Opcodes.ASM9) {
			private String source = defaultSource;

			@Override
			public void visitSource(String file, String debug) {
				if (file != null) {
					// The class file holds only the file name, so the package path goes first
					this.source = packagePath + file;
				}
			}

			@Override
			public MethodVisitor visitMethod(int access, String name, String descriptor, String signature,
					String[] exceptions) {
				return new MethodVisitor(Opcodes.ASM9) {
					private int line;

					@Override
					public void visitLineNumber(int lineNumber, Label start) {
						this.line = lineNumber;
					}

					@Override
					public void visitMethodInsn(int opcode, String owner, String called, String calledDescriptor,
							boolean isInterface) {
						if (opcode == Opcodes.INVOKESTATIC && isSystemDatabaseClass(owner)) {
							notices.add(compileNotice(source, this.line, owner, called));
						}
					}
				};
			}
		}, ClassReader.SKIP_FRAMES);
		return notices;
	}

	/**
	 * The compile notice for one static call to a class that works on a system
	 * database.
	 *
	 * @param source the source file the call is in
	 * @param line   the line of the call
	 * @param owner  the internal name of the class the call names
	 * @param name   the method
	 * @return the notice
	 */
	private static CompileNotice compileNotice(String source, int line, String owner, String name) {
		String call = owner.substring(owner.lastIndexOf('/') + 1).replace('$', '.') + "." + name;
		String replacement = customReactorSecurityReplacement(owner, name);
		String instead = replacement == null ? null : "; call CustomReactorSecurity." + replacement + " instead";
		if (isRefusedSystemDatabaseCall(owner, name)) {
			return new CompileNotice(source, line, true,
					call + " is not available to custom reactors and throws when it runs"
							+ (instead == null
									? "; the platform's reactors, run through Pixel, read and change this data"
									: instead));
		}
		return new CompileNotice(source, line, false,
				call + " is deprecated in custom reactors"
						+ (instead == null
								? "; CustomReactorSecurity answers the permission questions custom reactors ask"
								: instead));
	}

	/**
	 * The {@link prerna.auth.CustomReactorSecurity} method that replaces a direct
	 * call, looked up on the class the call names and then on its superclasses.
	 *
	 * @param owner the internal name of the class the call names
	 * @param name  the method
	 * @return the replacing method's name, or null when there is none
	 */
	private static String customReactorSecurityReplacement(String owner, String name) {
		String replacement = CUSTOM_REACTOR_SECURITY_REPLACEMENTS.get(owner + "." + name);
		if (replacement != null) {
			return replacement;
		}
		for (String ancestor : platformSuperclasses(owner)) {
			replacement = CUSTOM_REACTOR_SECURITY_REPLACEMENTS.get(ancestor + "." + name);
			if (replacement != null) {
				return replacement;
			}
		}
		return null;
	}

	/**
	 * True for a class of the security utilities package itself, without its
	 * sub-packages.
	 *
	 * @param internalName the internal name of a class
	 * @return true if the class is a security utility
	 */
	private static boolean isSecurityUtility(String internalName) {
		return internalName.startsWith(SECURITY_UTILITIES_PACKAGE)
				&& internalName.indexOf('/', SECURITY_UTILITIES_PACKAGE.length()) < 0;
	}

	/**
	 * The superclasses of a class the platform loads, as internal names, nearest
	 * first. The class is looked at without being initialized. A class the platform
	 * cannot load, such as a project's own, has none.
	 *
	 * @param internalName the internal name of the class
	 * @return its superclasses
	 */
	private static List<String> platformSuperclasses(String internalName) {
		List<String> superclasses = new ArrayList<>();
		// An array type skips the lookup: its only superclass is Object
		if (internalName.startsWith("[")) {
			return superclasses;
		}
		try {
			Class<?> type = Class.forName(internalName.replace('/', '.'), false,
					SemossClassLoader.class.getClassLoader());
			for (Class<?> parent = type.getSuperclass(); parent != null; parent = parent.getSuperclass()) {
				superclasses.add(parent.getName().replace('.', '/'));
			}
		} catch (ClassNotFoundException | LinkageError e) {
			classLogger.debug("No platform class {} to look up refused calls on", internalName);
		}
		return superclasses;
	}

	/**
	 * One rule table out of the loader's own entries and the entries each shared
	 * library's sandbox class lists. A class with entries in two places stops the
	 * loader from starting, so each class's rules live in one place.
	 *
	 * @param <V>       the type of an entry
	 * @param own       the loader's own entries
	 * @param libraries the entries of each library's sandbox class
	 * @return the combined table
	 */
	private static <V> Map<String, V> withLibraryRules(Map<String, V> own, List<Map<String, V>> libraries) {
		Map<String, V> all = new HashMap<>(own);
		for (Map<String, V> library : libraries) {
			for (Map.Entry<String, V> entry : library.entrySet()) {
				if (all.putIfAbsent(entry.getKey(), entry.getValue()) != null) {
					throw new IllegalStateException(entry.getKey() + " has sandbox rules in two places");
				}
			}
		}
		return Collections.unmodifiableMap(all);
	}

	/**
	 * Every name in a set of name sets.
	 *
	 * @param sets the sets
	 * @return their union
	 */
	private static Set<String> union(List<Set<String>> sets) {
		Set<String> all = new HashSet<>();
		for (Set<String> set : sets) {
			all.addAll(set);
		}
		return Collections.unmodifiableSet(all);
	}

	/**
	 * Every name in a list of name lists, in order.
	 *
	 * @param lists the lists
	 * @return the names
	 */
	private static List<String> concat(List<List<String>> lists) {
		List<String> all = new ArrayList<>();
		for (List<String> list : lists) {
			all.addAll(list);
		}
		return Collections.unmodifiableList(all);
	}

	/**
	 * True when project reactor code uses the platform's own copy of a class: a
	 * {@code java.*} or {@code prerna.*} class, or a class of a shared library.
	 *
	 * @param name             fully-qualified class name
	 * @param approvedPackages the packages an admin approved, as name prefixes
	 * @return true if the class is shared with the platform
	 */
	static boolean isSharedWithPlatform(String name, List<String> approvedPackages) {
		if (name.startsWith("java.") || name.startsWith(PLATFORM_PACKAGE)) {
			return true;
		}
		int nested = name.indexOf('$');
		String outer = nested < 0 ? name : name.substring(0, nested);
		// The classes and packages kept out of a shared package are checked before
		// the shared rules below, which would otherwise match them
		if (UNSHARED_LIBRARY_CLASSES.contains(outer)) {
			return false;
		}
		for (String unshared : SandboxedJackson.UNSHARED_PACKAGES) {
			if (name.startsWith(unshared)) {
				return false;
			}
		}
		if (SHARED_LIBRARY_CLASSES.contains(outer)) {
			return true;
		}
		for (String shared : SHARED_LIBRARY_PACKAGES) {
			if (name.startsWith(shared)) {
				return true;
			}
		}
		for (String approved : approvedPackages) {
			if (name.startsWith(approved)) {
				return true;
			}
		}
		// An exact package shares only the classes directly in it
		int packageEnd = outer.lastIndexOf('.');
		return packageEnd > 0 && SHARED_LIBRARY_EXACT_PACKAGES.contains(outer.substring(0, packageEnd));
	}

	/**
	 * The rewritten class file of a library class that a project gets its own copy
	 * of. A library on the platform classpath that is not shared is loaded this
	 * way, so the sandbox rules apply to it like they do to the project's own code.
	 *
	 * @param name             fully-qualified class name
	 * @param platform         the loader of the platform classpath, or null
	 * @param approvedPackages the packages an admin approved, as name prefixes
	 * @return the sandboxed class file, or null when the class is shared with the
	 *         platform, is a JDK class, or is not on the platform classpath
	 * @throws ClassNotFoundException if the class file cannot be read, or the
	 *                                sandbox refuses it
	 */
	static byte[] sandboxedLibraryCopy(String name, ClassLoader platform, List<String> approvedPackages)
			throws ClassNotFoundException {
		if (platform == null || isSharedWithPlatform(name, approvedPackages)) {
			return null;
		}
		String classFile = name.replace('.', '/') + ".class";
		// A JDK class, which the JDK's platform class loader finds, is never copied
		if (ClassLoader.getPlatformClassLoader().getResource(classFile) != null) {
			return null;
		}
		URL resource = platform.getResource(classFile);
		// A jrt url means the class comes from the JDK's runtime image
		if (resource == null || "jrt".equals(resource.getProtocol())) {
			return null;
		}
		byte[] original;
		try (InputStream in = resource.openStream()) {
			original = in.readAllBytes();
		} catch (IOException e) {
			throw new ClassNotFoundException("Could not read library class '" + name + "'", e);
		}
		try {
			return applyBytecodeTransformations(original);
		} catch (SecurityException e) {
			throw new ClassNotFoundException("Class '" + name + "' blocked by sandbox: " + e.getMessage(), e);
		} catch (IllegalArgumentException e) {
			throw new ClassNotFoundException("Class '" + name + "' cannot be sandbox-transformed: " + e.getMessage(),
					e);
		}
	}

	/**
	 * Applies the block list to the two-argument form as well, which is the one a
	 * child loader, such as the loader of a project's jars, calls on its parent. A
	 * library that is not shared with the platform is loaded as the project's own
	 * sandboxed copy.
	 */
	@Override
	protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
		if (isReflectionApiBlocked(name)) {
			throw new ClassNotFoundException("Access to '" + name + "' is not permitted in project reactors");
		}
		synchronized (getClassLoadingLock(name)) {
			Class<?> loaded = findLoadedClass(name);
			if (loaded == null) {
				byte[] copy = sandboxedLibraryCopy(name, getParent(), this.approvedPackages);
				// A class shared with the platform, a JDK class, or one the platform
				// classpath does not hold goes through the usual parent first lookup
				if (copy == null) {
					return super.loadClass(name, resolve);
				}
				loaded = defineClass(name, copy, 0, copy.length);
			}
			if (resolve) {
				resolveClass(loaded);
			}
			return loaded;
		}
	}

	/**
	 * Loads a class under the block list: first the way
	 * {@link #loadClass(String, boolean)} finds it, and then from the project
	 * folder. A {@code prerna.*} class only ever comes from the platform, never
	 * from the project folder.
	 *
	 * @param name the fully qualified name of the class
	 * @return the class, or null when the project folder has no readable class file
	 *         for it either
	 * @throws ClassNotFoundException if the class is blocked, the sandbox refuses
	 *                                it, or it is a {@code prerna.*} class the
	 *                                platform does not have
	 */
	@Override
	public Class<?> loadClass(String name) throws ClassNotFoundException {
		if (isReflectionApiBlocked(name)) {
			throw new ClassNotFoundException("Access to '" + name + "' is not permitted in project reactors");
		}
		Class retClass = null;
		// see if it is already loaded or in the classpath
		try {
			retClass = super.loadClass(name);
		} catch (ClassNotFoundException e) {
			// Only the sandbox refusing or failing to read a library class gives a
			// cause, and that error stands; a plain not found goes on to the project
			// folder
			if (e.getCause() != null) {
				throw e;
			}
		}

		if (retClass == null) {
			if (name != null && name.startsWith("prerna.")) {
				classLogger.warn(
						"Project reactor requested prerna.* class '{}' - not found in application classpath, denying load from project folder",
						name);
				throw new ClassNotFoundException(
						"Classes in 'prerna.*' packages cannot be loaded from project reactor folders: " + name);
			}
			classLogger.info("Project Specific Class {}", name);
			retClass = getClass(name);
		}
		return retClass;
	}

	/**
	 * Reads a class file from the project folder. A project's jars have a loader of
	 * their own, {@link SemossProjectJarClassLoader}.
	 *
	 * @param name the path of the .class file, relative to the folder
	 * @return the content of the class file
	 * @throws IOException if the file is missing or cannot be read
	 */
	private byte[] loadClassData(String name) throws IOException {
		try (FileInputStream stream = new FileInputStream(new File(folder + "/" + name))) {
			return stream.readAllBytes();
		}
	}

	/**
	 * Always throws, like the JDK method it calls: the classes of the project
	 * folder are loaded by {@link #loadClass(String)}.
	 *
	 * @param name the fully qualified name of the class
	 * @return nothing, since the method always throws
	 * @throws ClassNotFoundException always
	 */
	@Override
	protected Class findClass(String name) throws ClassNotFoundException {
		return super.findClass(name);
	}

	// =========================================================================
	// Bytecode transformation
	// =========================================================================

	/**
	 * Maps each intercepted internal class name to its constructor descriptor(s),
	 * and for each descriptor the replacement factory method name and descriptor.
	 * The factories are in {@link SandboxedJavaExecution}, or in the shared
	 * library's sandbox class that {@link #REDIRECT_FACTORY_OWNERS} names.
	 *
	 * <p>
	 * Layout:
	 * {@code classInternalName -> constructorDescriptor -> [factoryName, factoryDescriptor]}
	 *
	 * <p>
	 * Every constructor overload of each type has an entry, since a constructor
	 * without one is replaced with a call that throws. Constructors that carry no
	 * path information (e.g. {@code FileDescriptor}-based ones) are mapped to
	 * passthrough factories.
	 */
	private static final Map<String, Map<String, String[]>> CONSTRUCTOR_REDIRECTS;

	/**
	 * The class that holds the factory methods for a redirected class, by internal
	 * name: {@link SandboxedClassLoading} for the URL class loader, and a shared
	 * library's sandbox class for the redirects it lists. Every other redirect goes
	 * to {@link SandboxedJavaExecution}.
	 */
	private static final Map<String, String> REDIRECT_FACTORY_OWNERS;

	static {
		Map<String, Map<String, String[]>> m = new HashMap<>();

		// java.io.File - all four public constructors
		Map<String, String[]> file = new HashMap<>();
		file.put("(Ljava/lang/String;)V", new String[] { "file", "(Ljava/lang/String;)Ljava/io/File;" });
		file.put("(Ljava/lang/String;Ljava/lang/String;)V",
				new String[] { "file", "(Ljava/lang/String;Ljava/lang/String;)Ljava/io/File;" });
		file.put("(Ljava/io/File;Ljava/lang/String;)V",
				new String[] { "file", "(Ljava/io/File;Ljava/lang/String;)Ljava/io/File;" });
		file.put("(Ljava/net/URI;)V", new String[] { "file", "(Ljava/net/URI;)Ljava/io/File;" });
		m.put("java/io/File", file);

		// java.io.FileInputStream - all three public constructors
		Map<String, String[]> fis = new HashMap<>();
		fis.put("(Ljava/lang/String;)V",
				new String[] { "fileInputStream", "(Ljava/lang/String;)Ljava/io/FileInputStream;" });
		fis.put("(Ljava/io/File;)V", new String[] { "fileInputStream", "(Ljava/io/File;)Ljava/io/FileInputStream;" });
		fis.put("(Ljava/io/FileDescriptor;)V",
				new String[] { "fileInputStream", "(Ljava/io/FileDescriptor;)Ljava/io/FileInputStream;" });
		m.put("java/io/FileInputStream", fis);

		// java.io.FileOutputStream - all five public constructors
		Map<String, String[]> fos = new HashMap<>();
		fos.put("(Ljava/lang/String;)V",
				new String[] { "fileOutputStream", "(Ljava/lang/String;)Ljava/io/FileOutputStream;" });
		fos.put("(Ljava/lang/String;Z)V",
				new String[] { "fileOutputStream", "(Ljava/lang/String;Z)Ljava/io/FileOutputStream;" });
		fos.put("(Ljava/io/File;)V", new String[] { "fileOutputStream", "(Ljava/io/File;)Ljava/io/FileOutputStream;" });
		fos.put("(Ljava/io/File;Z)V",
				new String[] { "fileOutputStream", "(Ljava/io/File;Z)Ljava/io/FileOutputStream;" });
		fos.put("(Ljava/io/FileDescriptor;)V",
				new String[] { "fileOutputStream", "(Ljava/io/FileDescriptor;)Ljava/io/FileOutputStream;" });
		m.put("java/io/FileOutputStream", fos);

		Map<String, String[]> loader = new HashMap<>();
		for (String arguments : List.of("[Ljava/net/URL;", "[Ljava/net/URL;Ljava/lang/ClassLoader;",
				"[Ljava/net/URL;Ljava/lang/ClassLoader;Ljava/net/URLStreamHandlerFactory;",
				"Ljava/lang/String;[Ljava/net/URL;Ljava/lang/ClassLoader;",
				"Ljava/lang/String;[Ljava/net/URL;Ljava/lang/ClassLoader;Ljava/net/URLStreamHandlerFactory;")) {
			loader.put("(" + arguments + ")V", new String[] { "urlClassLoader",
					"(" + arguments + CLASS_DESCRIPTOR + ")Ljava/net/URLClassLoader;" });
		}
		m.put(URL_CLASS_LOADER, loader);

		Map<String, String> owners = new HashMap<>();
		owners.put(URL_CLASS_LOADER, SANDBOX_CLASS_LOADING);
		for (Map.Entry<String, Map<String, Map<String, String[]>>> library : Map
				.of(SandboxedHikari.INTERNAL_NAME, SandboxedHikari.CONSTRUCTOR_REDIRECTS, SandboxedPdfBox.INTERNAL_NAME,
						SandboxedPdfBox.CONSTRUCTOR_REDIRECTS)
				.entrySet()) {
			for (Map.Entry<String, Map<String, String[]>> redirect : library.getValue().entrySet()) {
				if (m.putIfAbsent(redirect.getKey(), redirect.getValue()) != null) {
					throw new IllegalStateException(redirect.getKey() + " has constructor redirects in two places");
				}
				owners.put(redirect.getKey(), library.getKey());
			}
		}

		CONSTRUCTOR_REDIRECTS = Collections.unmodifiableMap(m);
		REDIRECT_FACTORY_OWNERS = Collections.unmodifiableMap(owners);
	}

	/**
	 * Applies the sandbox's rules to the calls of one class:
	 * <ul>
	 * <li>Redirects the constructors in {@link #CONSTRUCTOR_REDIRECTS}, such as
	 * {@code new File(...)} and {@code new FileInputStream(...)}, through factory
	 * methods that enforce the sandbox root.</li>
	 * <li>Puts the files, paths, URLs and XML sources the class hands to the JDK,
	 * the platform or a shared library under the path rule
	 * ({@link #ARGUMENT_RULES}, {@link #PATH_TEXT_ARGUMENTS},
	 * {@link #PLATFORM_PATH_ARGUMENTS} and {@link #ENGINE_PATH_ARGUMENTS}).</li>
	 * <li>Redirects {@code Paths.get(...)} and {@code Path.of(...)} through
	 * sandboxed equivalents.</li>
	 * <li>Replaces {@code System.getenv()} / {@code System.getenv(String)} with
	 * {@code null}, hiding host environment variables.</li>
	 * <li>Replaces the calls in {@link #BLOCKED_CALLS}, all
	 * {@code Runtime.exec(...)} overloads, and the static calls into a system
	 * database class that ask no security question with a call that throws
	 * {@link SecurityException}.</li>
	 * <li>Keeps every class loader the class gets or creates a sandbox loader, and
	 * every XML factory and JSON mapper it uses set up by the sandbox.</li>
	 * <li>Writes a class compiled for Java 1.4 or older at
	 * {@link #OLDEST_WRITTEN_VERSION}, so the class constants the rewritten calls
	 * pass are valid in it.</li>
	 * </ul>
	 * <p>
	 * Stack-map frames are rebuilt from scratch for a class file of Java 6 or
	 * newer, since the replacements change the frame layout; a type that is not on
	 * the classpath counts as {@code Object} when two types meet. An older class
	 * file has no frames, so only its stack and local sizes are recomputed, which
	 * also keeps the {@code jsr} and {@code ret} instructions older compilers write
	 * for {@code finally} blocks.
	 *
	 * @param original raw bytecode of the class to transform
	 * @return transformed bytecode
	 * @throws SecurityException        if the class extends a class project code
	 *                                  cannot extend, names a sandbox class, or
	 *                                  holds another thing the sandbox refuses when
	 *                                  a class loads
	 * @throws IllegalArgumentException if the class was compiled for a Java version
	 *                                  the ASM library does not know
	 */
	static byte[] applyBytecodeTransformations(byte[] original) {
		ClassReader cr = new ClassReader(original);
		// A first pass records how many local slots each method uses, so the rewrite
		// can keep values in the slots past them
		Map<String, Integer> methodLocals = new HashMap<>();
		cr.accept(new ClassVisitor(Opcodes.ASM9) {
			@Override
			public MethodVisitor visitMethod(int access, String name, String descriptor, String signature,
					String[] exceptions) {
				methodLocals.put(name + descriptor, 0);
				return new MethodVisitor(Opcodes.ASM9) {
					@Override
					public void visitMaxs(int maxStack, int maxLocals) {
						methodLocals.put(name + descriptor, maxLocals);
					}
				};
			}
		}, ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
		// The two bytes at offset 6 of a class file hold its major version
		int frames = cr.readUnsignedShort(6) < Opcodes.V1_6 ? ClassWriter.COMPUTE_MAXS : ClassWriter.COMPUTE_FRAMES;
		ClassWriter cw = new ClassWriter(cr, frames) {
			@Override
			protected String getCommonSuperClass(String type1, String type2) {
				try {
					return super.getCommonSuperClass(type1, type2);
				} catch (Exception e) {
					// ASM looks both types up on the platform class path, which does not have
					// the project's own classes
					return "java/lang/Object";
				}
			}
		};
		cr.accept(new SandboxClassVisitor(cw, methodLocals, approvedLibraryPackages()), ClassReader.SKIP_FRAMES);
		return cw.toByteArray();
	}

	// -------------------------------------------------------------------------
	// ASM visitor - class level
	// -------------------------------------------------------------------------

	/**
	 * Rewrites one class: refuses what a project class cannot extend or implement,
	 * moves a custom class loader under the sandbox, hands each method body to a
	 * {@link SandboxMethodVisitor}, and adds the methods that method references and
	 * inherited file methods go through.
	 */
	private static final class SandboxClassVisitor extends ClassVisitor {

		private final Map<String, Integer> methodLocals;
		private final Set<String> declaredMethods;
		private final List<String> approvedPackages;
		private final List<Handle> references = new ArrayList<>();
		private String className;
		private String originalSuper;
		private String sandboxSuper;
		private boolean isInterface;

		/**
		 * Prepares the rewrite of one class.
		 *
		 * @param cv               the visitor that takes the rewritten class
		 * @param methodLocals     each method the class declares, by its name and
		 *                         descriptor together, with the number of local slots
		 *                         it uses
		 * @param approvedPackages the library packages an admin approved for sharing
		 *                         with project code, as name prefixes
		 */
		SandboxClassVisitor(ClassVisitor cv, Map<String, Integer> methodLocals, List<String> approvedPackages) {
			super(Opcodes.ASM9, cv);
			this.methodLocals = methodLocals;
			this.declaredMethods = methodLocals.keySet();
			this.approvedPackages = approvedPackages;
		}

		/**
		 * Moves a class that extends a JDK class loader onto the sandbox class that
		 * stands in for it, and refuses a class that extends a sandbox class or
		 * overrides {@code loadClass}. A class compiled for Java 1.4 or older is
		 * written at {@link #OLDEST_WRITTEN_VERSION}.
		 */
		@Override
		public void visit(int version, int access, String name, String signature, String superName,
				String[] interfaces) {
			refuseSandboxClass(superName);
			if (superName != null
					&& (inheritsBlockedCalls(superName) || FILE.equals(superName) || isSystemDatabaseClass(superName)
							|| superName.startsWith(QUERY_WRAPPER_PACKAGE) || jsonMapperBase(superName) != null)) {
				throw new SecurityException(
						"Extending " + superName.replace('/', '.') + " is not permitted in project reactors");
			}
			if (interfaces != null) {
				for (String implemented : interfaces) {
					refuseSandboxClass(implemented);
				}
			}
			this.className = name;
			this.isInterface = (access & Opcodes.ACC_INTERFACE) != 0;
			this.originalSuper = superName;
			this.sandboxSuper = superName == null ? null : LOADER_BASES.get(superName);
			// ASM passes the minor version in the high 16 bits and the major version
			// in the low 16
			int writtenVersion = (version & 0xFFFF) < OLDEST_WRITTEN_VERSION ? OLDEST_WRITTEN_VERSION : version;
			if (this.sandboxSuper == null) {
				super.visit(writtenVersion, access, name, signature, superName, interfaces);
				return;
			}
			for (String loadClass : LOAD_CLASS_METHODS) {
				if (this.declaredMethods.contains(loadClass)) {
					throw new SecurityException("A class loader in a project reactor supplies its classes through "
							+ "findClass; overriding loadClass is not permitted");
				}
			}
			// A class's generic signature also names its superclass, so it is dropped
			// when the superclass is swapped
			super.visit(writtenVersion, access, name, null, this.sandboxSuper, interfaces);
		}

		@Override
		public AnnotationVisitor visitAnnotation(String descriptor, boolean visible) {
			return typingByDataRefused(descriptor, super.visitAnnotation(descriptor, visible));
		}

		@Override
		public FieldVisitor visitField(int access, String name, String descriptor, String signature, Object value) {
			return new FieldVisitor(Opcodes.ASM9, super.visitField(access, name, descriptor, signature, value)) {
				@Override
				public AnnotationVisitor visitAnnotation(String annotation, boolean visible) {
					return typingByDataRefused(annotation, super.visitAnnotation(annotation, visible));
				}
			};
		}

		@Override
		public MethodVisitor visitMethod(int access, String name, String descriptor, String signature,
				String[] exceptions) {
			MethodVisitor mv = super.visitMethod(access, name, descriptor, signature, exceptions);
			// The arguments fill the first local slots, after one for this unless the
			// method is static, and the rewrite keeps values in the slots past every
			// one the method uses
			int argumentSlots = (Type.getArgumentsAndReturnSizes(descriptor) >> 2)
					- ((access & Opcodes.ACC_STATIC) != 0 ? 1 : 0);
			int spareLocals = Math.max(argumentSlots, this.methodLocals.getOrDefault(name + descriptor, 0));
			String returned = Type.getReturnType(descriptor).getDescriptor();
			ValueRule returnRule = INPUT_SOURCE_DESCRIPTOR.equals(returned) ? INPUT_SOURCE_RULE
					: SOURCE_DESCRIPTOR.equals(returned) ? SOURCE_RULE : null;
			return new SandboxMethodVisitor(mv, this, this.className, this.originalSuper, this.sandboxSuper,
					this.declaredMethods, spareLocals, returnRule);
		}

		/**
		 * True when a class is on the platform's side of the sandbox: a JDK class, a
		 * platform class or a shared library class. A file a project hands to one of
		 * them is opened outside the rewrite, so it is put under the path rule first.
		 *
		 * @param owner the internal name of the class a call names
		 * @return true if the class is not project code
		 */
		boolean isPlatformSide(String owner) {
			if (owner.startsWith("[")) {
				return false;
			}
			for (String prefix : JDK_PREFIXES) {
				if (owner.startsWith(prefix)) {
					return true;
				}
			}
			return isSharedWithPlatform(owner.replace('/', '.'), this.approvedPackages);
		}

		/**
		 * True when a method reference points at a call the sandbox would change if
		 * project code made it directly: a rewritten or refused call, a constructor the
		 * sandbox replaces, a call that takes a path as text, or a call into the JDK,
		 * the platform or a shared library that takes a file or a path or returns a
		 * class loader.
		 *
		 * @param handle the method reference's target
		 * @return true if the reference has to run through the rewrite
		 */
		boolean isRewritten(Handle handle) {
			int tag = handle.getTag();
			if (tag != Opcodes.H_INVOKESTATIC && tag != Opcodes.H_INVOKEVIRTUAL && tag != Opcodes.H_INVOKEINTERFACE
					&& tag != Opcodes.H_NEWINVOKESPECIAL) {
				return false;
			}
			String owner = handle.getOwner();
			// the code of the class itself is rewritten where it stands
			if (owner.equals(this.className)) {
				return false;
			}
			if (isSandboxedMember(handle)) {
				return true;
			}
			if (!isPlatformSide(owner)) {
				return false;
			}
			// a class that has a rule of its own, or a method that takes a file or returns
			// a class loader
			String descriptor = handle.getDesc();
			if (CONSTRUCTOR_REDIRECTS.containsKey(owner) || PATH_TEXT_ARGUMENTS.containsKey(owner)
					|| PLATFORM_PATH_ARGUMENTS.containsKey(owner) || takesAFile(owner, handle.getName(), descriptor)
					|| LOADER_BASES.containsKey(owner) || FILE.equals(owner) || XML_FACTORY_LOOKUPS.containsKey(owner)
					|| XML_USES.containsKey(owner) || SYSTEM_ID_ARGUMENTS.containsKey(owner)
					|| XPATH_CLASSES.contains(owner) || jsonMapperBase(owner) != null
					|| jsonCodecUser(owner, handle.getName()) != null
					|| descriptor.endsWith(")" + CLASS_LOADER_DESCRIPTOR)
					|| descriptor.endsWith(")" + SandboxedPdfBox.PD_RECTANGLE_DESCRIPTOR)) {
				return true;
			}
			// an argument of one of these types has a rule, whatever class the method is in
			for (String argument : ARGUMENT_RULES.keySet()) {
				if (descriptor.contains(argument)) {
					return true;
				}
			}
			return false;
		}

		/**
		 * Stands in for a method reference the sandbox has to rewrite: a static method
		 * of this class that makes the same call. The method is written through the
		 * rewrite like any other, so the reference behaves exactly as the call would.
		 *
		 * @param handle the method reference's target
		 * @return a handle to the method of this class that makes the call
		 */
		Handle throughRewrite(Handle handle) {
			String ownerDescriptor = "L" + handle.getOwner() + ";";
			String descriptor = handle.getDesc();
			// A constructor reference returns the new object, and an instance method
			// reference takes the object it is called on as its first argument
			if (handle.getTag() == Opcodes.H_NEWINVOKESPECIAL) {
				descriptor = descriptor.substring(0, descriptor.lastIndexOf(')') + 1) + ownerDescriptor;
			} else if (handle.getTag() != Opcodes.H_INVOKESTATIC) {
				descriptor = "(" + ownerDescriptor + descriptor.substring(1);
			}
			String method = "sandbox$reference$" + this.references.size();
			this.references.add(handle);
			return new Handle(Opcodes.H_INVOKESTATIC, this.className, method, descriptor, this.isInterface);
		}

		/**
		 * The methods that take a file and that this class inherits from a platform
		 * class. A class loader has none here: the sandbox class it is moved onto has
		 * the rules for its files.
		 *
		 * @return the methods, empty when the class extends another project class
		 */
		private List<InheritedMethod> inheritedFiles() {
			if (this.isInterface || this.originalSuper == null || this.sandboxSuper != null
					|| !isPlatformSide(this.originalSuper)) {
				return List.of();
			}
			return inheritedFileMethods(this.originalSuper);
		}

		/**
		 * True when a call this class makes on itself runs a final method of the
		 * platform class it extends, and that method takes a file.
		 *
		 * @param owner      the internal name of the class the call names
		 * @param name       the method
		 * @param descriptor the method's descriptor
		 * @return true if the call is to such a method
		 */
		boolean callsInheritedFinalFileMethod(String owner, String name, String descriptor) {
			return owner.equals(this.className)
					&& inheritedFiles().stream().anyMatch(inherited -> Modifier.isFinal(inherited.access())
							&& inherited.name().equals(name) && inherited.descriptor().equals(descriptor));
		}

		/**
		 * Gives the class its own version of each method it inherits from a platform
		 * class that takes a file, unless it declares the method itself. A call to the
		 * method can name this class, which says nothing about the platform method
		 * behind it. This version makes the call to the platform class, through the
		 * rewrite like any other, so the file follows the path rule. A final method
		 * cannot have one, see
		 * {@link #callsInheritedFinalFileMethod(String, String, String)}.
		 */
		private void keepInheritedFilesInSandbox() {
			for (InheritedMethod inherited : inheritedFiles()) {
				if (Modifier.isFinal(inherited.access())
						|| this.declaredMethods.contains(inherited.name() + inherited.descriptor())) {
					continue;
				}
				boolean isStatic = Modifier.isStatic(inherited.access());
				int access = inherited.access() & (Opcodes.ACC_PUBLIC | Opcodes.ACC_PROTECTED | Opcodes.ACC_STATIC);
				MethodVisitor mv = visitMethod(access | Opcodes.ACC_SYNTHETIC, inherited.name(), inherited.descriptor(),
						null, null);
				mv.visitCode();
				int local = 0;
				if (!isStatic) {
					mv.visitVarInsn(Opcodes.ALOAD, local++);
				}
				for (Type argument : Type.getArgumentTypes(inherited.descriptor())) {
					mv.visitVarInsn(argument.getOpcode(Opcodes.ILOAD), local);
					local += argument.getSize();
				}
				mv.visitMethodInsn(isStatic ? Opcodes.INVOKESTATIC : Opcodes.INVOKESPECIAL, this.originalSuper,
						inherited.name(), inherited.descriptor(), false);
				mv.visitInsn(Type.getReturnType(inherited.descriptor()).getOpcode(Opcodes.IRETURN));
				// The class writer works out the stack and local sizes
				mv.visitMaxs(0, 0);
				mv.visitEnd();
			}
		}

		/**
		 * Adds the methods {@link #throughRewrite(Handle)} handed out and the ones
		 * {@link #keepInheritedFilesInSandbox()} writes.
		 */
		@Override
		public void visitEnd() {
			keepInheritedFilesInSandbox();
			int visibility = this.isInterface ? Opcodes.ACC_PUBLIC : Opcodes.ACC_PRIVATE;
			for (int i = 0; i < this.references.size(); i++) {
				Handle handle = this.references.get(i);
				boolean constructs = handle.getTag() == Opcodes.H_NEWINVOKESPECIAL;
				boolean isStatic = handle.getTag() == Opcodes.H_INVOKESTATIC;
				String ownerDescriptor = "L" + handle.getOwner() + ";";
				String descriptor = handle.getDesc();
				if (constructs) {
					descriptor = descriptor.substring(0, descriptor.lastIndexOf(')') + 1) + ownerDescriptor;
				} else if (!isStatic) {
					descriptor = "(" + ownerDescriptor + descriptor.substring(1);
				}
				// This visitor's own visitMethod wraps the new method in the rewrite, so the
				// call it makes is sandboxed like any other
				MethodVisitor mv = visitMethod(visibility | Opcodes.ACC_STATIC | Opcodes.ACC_SYNTHETIC,
						"sandbox$reference$" + i, descriptor, null, null);
				mv.visitCode();
				if (constructs) {
					mv.visitTypeInsn(Opcodes.NEW, handle.getOwner());
					mv.visitInsn(Opcodes.DUP);
				}
				int local = 0;
				for (Type argument : Type.getArgumentTypes(descriptor)) {
					mv.visitVarInsn(argument.getOpcode(Opcodes.ILOAD), local);
					local += argument.getSize();
				}
				if (constructs) {
					mv.visitMethodInsn(Opcodes.INVOKESPECIAL, handle.getOwner(), "<init>", handle.getDesc(), false);
				} else {
					int opcode = isStatic ? Opcodes.INVOKESTATIC
							: handle.getTag() == Opcodes.H_INVOKEINTERFACE ? Opcodes.INVOKEINTERFACE
									: Opcodes.INVOKEVIRTUAL;
					mv.visitMethodInsn(opcode, handle.getOwner(), handle.getName(), handle.getDesc(),
							handle.isInterface());
				}
				mv.visitInsn(Type.getReturnType(descriptor).getOpcode(Opcodes.IRETURN));
				// The class writer works out the stack and local sizes
				mv.visitMaxs(0, 0);
				mv.visitEnd();
			}
			super.visitEnd();
		}
	}

	/**
	 * Refuses a Jackson {@code @JsonTypeInfo} that names classes in the JSON, which
	 * would have a mapper create objects of whatever class the data asks for.
	 *
	 * @param descriptor the annotation's descriptor
	 * @param next       the visitor the annotation goes on to
	 * @return a visitor that throws on such a setting, or {@code next} for any
	 *         other annotation
	 */
	private static AnnotationVisitor typingByDataRefused(String descriptor, AnnotationVisitor next) {
		if (!SandboxedJackson.JSON_TYPE_INFO.equals(descriptor)) {
			return next;
		}
		return new AnnotationVisitor(Opcodes.ASM9, next) {
			@Override
			public void visitEnum(String name, String enumDescriptor, String value) {
				if ("use".equals(name) && SandboxedJackson.JSON_TYPE_BY_CLASS_NAME.contains(value)) {
					throw new SecurityException(
							"@JsonTypeInfo that names classes in the JSON is not permitted in project reactors");
				}
				super.visitEnum(name, enumDescriptor, value);
			}
		};
	}

	// -------------------------------------------------------------------------
	// ASM visitor - method level
	// -------------------------------------------------------------------------

	/**
	 * Rewrites individual bytecode instructions inside each method body.
	 *
	 * <h3>Constructor redirect strategy</h3>
	 * <p>
	 * Java compilers always emit
	 * {@code NEW T; DUP; [push args]; INVOKESPECIAL T.<init>}. We suppress the
	 * {@code NEW} and its companion {@code DUP}, then at {@code INVOKESPECIAL} time
	 * we emit {@code INVOKESTATIC SandboxedJavaExecution.factory(args)} instead.
	 * The factory returns an already-initialized instance, leaving the stack in
	 * exactly the same state as the original sequence would have.
	 *
	 * <p>
	 * Nesting (e.g. {@code new FileInputStream(new File("x"))}) is handled
	 * correctly by maintaining a LIFO stack of suppressed {@code NEW} types: the
	 * innermost {@code INVOKESPECIAL} always matches the innermost suppressed
	 * {@code NEW}.
	 */
	private static final class SandboxMethodVisitor extends MethodVisitor {

		/**
		 * LIFO stack of internal class names for {@code NEW} instructions we have
		 * suppressed. Each entry is waiting for its matching
		 * {@code INVOKESPECIAL <init>}.
		 */
		private final Deque<String> pendingNews = new ArrayDeque<>();

		/**
		 * Set to {@code true} immediately after suppressing a {@code NEW} so that the
		 * very next {@code DUP} instruction (which always immediately follows
		 * {@code NEW} in compiler-generated bytecode) is also suppressed.
		 */
		private boolean suppressNextDup = false;

		private final SandboxClassVisitor owner;
		private final String className;
		private final String originalSuper;
		private final String sandboxSuper;
		private final Set<String> declaredMethods;

		/**
		 * The first local variable slot the method does not use, free for holding
		 * arguments while one under them is put under the path rule.
		 */
		private final int spareLocals;

		/**
		 * The rule for what the method returns, when it returns an XML source that a
		 * parser may have asked for, such as a resolver does.
		 */
		private final ValueRule returnRule;

		/**
		 * Prepares the rewrite of one method's body.
		 *
		 * @param mv              the visitor that takes the rewritten method
		 * @param owner           the visitor of the class the method is in
		 * @param className       the internal name of that class
		 * @param originalSuper   the internal name of the class it extends in its own
		 *                        bytecode
		 * @param sandboxSuper    the internal name of the sandbox class it is moved
		 *                        onto, or null when it does not extend a JDK class
		 *                        loader
		 * @param declaredMethods the methods the class declares, each by its name and
		 *                        descriptor together
		 * @param spareLocals     the first local slot the method does not use
		 * @param returnRule      the rule for the value the method returns, or null
		 *                        when it has none
		 */
		SandboxMethodVisitor(MethodVisitor mv, SandboxClassVisitor owner, String className, String originalSuper,
				String sandboxSuper, Set<String> declaredMethods, int spareLocals, ValueRule returnRule) {
			super(Opcodes.ASM9, mv);
			this.owner = owner;
			this.spareLocals = spareLocals;
			this.returnRule = returnRule;
			this.className = className;
			this.originalSuper = originalSuper;
			this.sandboxSuper = sandboxSuper;
			this.declaredMethods = declaredMethods;
		}

		@Override
		public AnnotationVisitor visitAnnotation(String descriptor, boolean visible) {
			return typingByDataRefused(descriptor, super.visitAnnotation(descriptor, visible));
		}

		@Override
		public AnnotationVisitor visitParameterAnnotation(int parameter, String descriptor, boolean visible) {
			return typingByDataRefused(descriptor, super.visitParameterAnnotation(parameter, descriptor, visible));
		}

		@Override
		public void visitTypeInsn(int opcode, String type) {
			refuseSandboxClass(type);
			if (opcode == Opcodes.NEW && isSecurityUtility(type)) {
				throw new SecurityException(
						"Creating " + type.replace('/', '.') + " is not permitted in project reactors");
			}
			if (opcode == Opcodes.NEW && CONSTRUCTOR_REDIRECTS.containsKey(type)) {
				pendingNews.push(type);
				suppressNextDup = true;
				// Do NOT emit the NEW - factory method replaces the whole sequence.
			} else {
				suppressNextDup = false;
				super.visitTypeInsn(opcode, type);
				// A cast to ClassLoader swaps a loader from outside the sandbox for this
				// class's sandbox loader. A cast to a narrower JDK loader type cannot be
				// swapped, so only a sandbox loader passes, and the cast runs again on the
				// ClassLoader the check returns
				if (opcode == Opcodes.CHECKCAST) {
					if (CLASS_LOADER.equals(type)) {
						keepLoaderInSandbox();
					} else if (LOADER_BASES.containsKey(type)) {
						super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX_CLASS_LOADING, "requireSandboxLoader",
								"(" + CLASS_LOADER_DESCRIPTOR + ")" + CLASS_LOADER_DESCRIPTOR, false);
						super.visitTypeInsn(Opcodes.CHECKCAST, type);
					}
				}
			}
		}

		/**
		 * Keeps a class loader read from a field in the sandbox, hands out a copy of a
		 * page size PDFBox shares, refuses a field of a sandbox class, and replaces an
		 * assignment to a static field of a JDK, platform or shared library class,
		 * which every user of the JVM would see, with a call that throws.
		 */
		@Override
		public void visitFieldInsn(int opcode, String owner, String name, String descriptor) {
			suppressNextDup = false;
			refuseSandboxClass(owner);
			if (opcode == Opcodes.PUTSTATIC && this.owner.isPlatformSide(owner)) {
				super.visitInsn(Type.getType(descriptor).getSize() == 2 ? Opcodes.POP2 : Opcodes.POP);
				super.visitLdcInsn(owner.substring(owner.lastIndexOf('/') + 1) + "." + name);
				super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "blockCall", "(Ljava/lang/String;)V", false);
				return;
			}
			super.visitFieldInsn(opcode, owner, name, descriptor);
			if ((opcode == Opcodes.GETFIELD || opcode == Opcodes.GETSTATIC)
					&& CLASS_LOADER_DESCRIPTOR.equals(descriptor)) {
				keepLoaderInSandbox();
			} else if (opcode == Opcodes.GETSTATIC && SandboxedPdfBox.PD_RECTANGLE_DESCRIPTOR.equals(descriptor)) {
				unsharePageSize();
			}
		}

		/**
		 * With a class loader on top of the stack, swaps it for the sandbox loader of
		 * this class unless it is a sandbox loader already.
		 */
		private void keepLoaderInSandbox() {
			super.visitLdcInsn(Type.getObjectType(this.className));
			super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX_CLASS_LOADING, "sandboxLoader",
					"(" + CLASS_LOADER_DESCRIPTOR + CLASS_DESCRIPTOR + ")" + CLASS_LOADER_DESCRIPTOR, false);
		}

		/**
		 * With a PDFBox rectangle on top of the stack, swaps it for a copy when it is a
		 * page size every document shares.
		 */
		private void unsharePageSize() {
			super.visitMethodInsn(Opcodes.INVOKESTATIC, SandboxedPdfBox.INTERNAL_NAME, "unsharedPageSize",
					"(" + SandboxedPdfBox.PD_RECTANGLE_DESCRIPTOR + ")" + SandboxedPdfBox.PD_RECTANGLE_DESCRIPTOR,
					false);
		}

		/**
		 * Writes a call as it is, then keeps the class loader it returns, if it returns
		 * one, in the sandbox, and swaps a page size PDFBox shares that it returns for
		 * a copy.
		 *
		 * @param opcode     the call instruction, such as INVOKEVIRTUAL
		 * @param owner      the internal name of the class the call names
		 * @param name       the method called
		 * @param descriptor the method's descriptor
		 * @param itf        whether the class the call names is an interface
		 */
		private void callKeepingResultInSandbox(int opcode, String owner, String name, String descriptor, boolean itf) {
			super.visitMethodInsn(opcode, owner, name, descriptor, itf);
			if (descriptor.endsWith(")" + CLASS_LOADER_DESCRIPTOR)) {
				keepLoaderInSandbox();
			} else if (descriptor.endsWith(")" + SandboxedPdfBox.PD_RECTANGLE_DESCRIPTOR)) {
				unsharePageSize();
			}
		}

		/**
		 * The sandbox class a loader call moves to when it names a JDK loader class, or
		 * the same owner when it names a project class.
		 *
		 * @param owner the internal name of the class the call names
		 * @return the internal name of the class to call instead
		 */
		private String loaderOwner(String owner) {
			return LOADER_BASES.getOrDefault(owner, owner);
		}

		/**
		 * True when this class declares a method itself, which makes a call to it a
		 * call to the project's own code.
		 *
		 * @param owner      the internal name of the class the call names
		 * @param name       the method called
		 * @param descriptor the method's descriptor
		 * @return true if the call is to a method this class declares
		 */
		private boolean declaresItself(String owner, String name, String descriptor) {
			return owner.equals(this.className) && this.declaredMethods.contains(name + descriptor);
		}

		@Override
		public void visitInsn(int opcode) {
			// Suppress the DUP that always immediately follows a suppressed NEW.
			if (opcode == Opcodes.DUP && suppressNextDup) {
				suppressNextDup = false;
				return;
			}
			suppressNextDup = false;
			if (opcode == Opcodes.ARETURN && this.returnRule != null) {
				apply(this.returnRule);
			}
			super.visitInsn(opcode);
		}

		/**
		 * Writes one call under the sandbox's rules, the first that covers it: a
		 * constructor or an XML call that has a stand-in, a call on a class loader, a
		 * refused call, which is replaced with one that throws, and the {@code System},
		 * {@code Class}, {@code Runtime} and file calls that have a sandboxed version.
		 * The files and paths among the arguments are put under the path rule first
		 * ({@link #keepPathsInSandbox}). Any other call is written as it is, with the
		 * class loader it returns, if any, kept in the sandbox.
		 */
		@Override
		public void visitMethodInsn(int opcode, String owner, String name, String descriptor, boolean itf) {
			suppressNextDup = false;
			refuseSandboxClass(owner);

			// ------------------------------------------------------------------
			// Constructor redirect: replace NEW+DUP+INVOKESPECIAL with a static
			// factory call whose return type is the constructed object.
			// ------------------------------------------------------------------
			if (opcode == Opcodes.INVOKESPECIAL && "<init>".equals(name) && !pendingNews.isEmpty()
					&& owner.equals(pendingNews.peek())) {
				pendingNews.pop();
				Map<String, String[]> ctorMap = CONSTRUCTOR_REDIRECTS.get(owner);
				String[] factory = ctorMap != null ? ctorMap.get(descriptor) : null;
				if (factory != null) {
					// The URLClassLoader factories also take the calling class, as their last
					// argument
					if (URL_CLASS_LOADER.equals(owner)) {
						super.visitLdcInsn(Type.getObjectType(this.className));
					}
					// factory[0] = method name, factory[1] = method descriptor
					super.visitMethodInsn(Opcodes.INVOKESTATIC, REDIRECT_FACTORY_OWNERS.getOrDefault(owner, SANDBOX),
							factory[0], factory[1], false);
				} else {
					// Unknown overload for a sandboxed type - pop args and block.
					for (Type argType : Type.getArgumentTypes(descriptor)) {
						super.visitInsn(argType.getSize() == 2 ? Opcodes.POP2 : Opcodes.POP);
					}
					super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "blockUnknownConstructor", "()V", false);
					super.visitInsn(Opcodes.ACONST_NULL); // unreachable; satisfies verifier
				}
				return;
			}

			// An XML factory lookup drops its arguments, such as a factory class name or
			// a loader, and gets the JDK's own factory, hardened. SchemaFactory keeps its
			// first argument, the schema language, and a lookup with NS in its name gets
			// the namespace aware factory
			String xmlFactory = opcode == Opcodes.INVOKESTATIC ? XML_FACTORY_LOOKUPS.get(owner) : null;
			if (xmlFactory != null && XML_FACTORY_LOOKUP_METHODS.contains(name)) {
				Type[] arguments = Type.getArgumentTypes(descriptor);
				boolean keepsLanguage = "schemaFactory".equals(xmlFactory) && arguments.length > 0;
				for (int i = arguments.length - 1; i >= (keepsLanguage ? 1 : 0); i--) {
					super.visitInsn(arguments[i].getSize() == 2 ? Opcodes.POP2 : Opcodes.POP);
				}
				super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX_XML, xmlFactory + (name.contains("NS") ? "NS" : ""),
						(keepsLanguage ? "(" + STRING_DESCRIPTOR + ")" : "()")
								+ Type.getReturnType(descriptor).getDescriptor(),
						false);
				return;
			}
			// An XPath evaluation that reads an InputSource goes to the SandboxedXml
			// method of the same name, which takes the XPath or expression first
			if (opcode == Opcodes.INVOKEINTERFACE && XPATH_CLASSES.contains(owner)
					&& descriptor.contains(INPUT_SOURCE_DESCRIPTOR)) {
				super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX_XML, name,
						"(L" + owner + ";" + descriptor.substring(1), false);
				return;
			}
			if (opcode == Opcodes.INVOKEVIRTUAL && "javax/xml/parsers/SAXParser".equals(owner)
					&& "getXMLReader".equals(name)) {
				super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX_XML, "xmlReader",
						"(Ljavax/xml/parsers/SAXParser;)Lorg/xml/sax/XMLReader;", false);
				return;
			}

			keepPathsInSandbox(opcode, owner, name, descriptor);

			// The super constructor call of a loader class goes to the sandbox loader it
			// extends instead, which also takes the class as its last argument
			if (opcode == Opcodes.INVOKESPECIAL && "<init>".equals(name) && this.sandboxSuper != null
					&& owner.equals(this.originalSuper)) {
				super.visitLdcInsn(Type.getObjectType(this.className));
				super.visitMethodInsn(Opcodes.INVOKESPECIAL, this.sandboxSuper, name,
						descriptor.replace(")V", CLASS_DESCRIPTOR + ")V"), false);
				return;
			}
			// defineClass on a loader goes to defineSandboxedClass, which rewrites the
			// class before it is defined, unless this class declares the defineClass
			// it calls
			if ("defineClass".equals(name) && DEFINE_CLASS_DESCRIPTORS.contains(descriptor)
					&& opcode != Opcodes.INVOKESTATIC && !declaresItself(owner, name, descriptor)) {
				super.visitMethodInsn(opcode, loaderOwner(owner), "defineSandboxedClass", descriptor, false);
				return;
			}
			// findSystemClass goes to findSandboxedSystemClass, which loads through the
			// sandbox's block list
			if ("findSystemClass".equals(name) && "(Ljava/lang/String;)Ljava/lang/Class;".equals(descriptor)
					&& opcode != Opcodes.INVOKESTATIC && !declaresItself(owner, name, descriptor)) {
				super.visitMethodInsn(opcode, loaderOwner(owner), "findSandboxedSystemClass", descriptor, false);
				return;
			}
			// Any other super call on the JDK loader goes to the sandbox loader that
			// stands in for it
			if (opcode == Opcodes.INVOKESPECIAL && this.sandboxSuper != null && owner.equals(this.originalSuper)) {
				callKeepingResultInSandbox(opcode, this.sandboxSuper, name, descriptor, itf);
				return;
			}
			if (opcode == Opcodes.INVOKESTATIC && URL_CLASS_LOADER.equals(owner) && "newInstance".equals(name)) {
				super.visitLdcInsn(Type.getObjectType(this.className));
				super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX_CLASS_LOADING, "urlClassLoader",
						descriptor.replace(")", CLASS_DESCRIPTOR + ")"), false);
				return;
			}
			if (opcode == Opcodes.INVOKEVIRTUAL && "java/lang/Class".equals(owner) && "newInstance".equals(name)
					&& "()Ljava/lang/Object;".equals(descriptor)) {
				super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX_CLASS_LOADING, "sandboxedNewInstance",
						"(" + CLASS_DESCRIPTOR + ")Ljava/lang/Object;", false);
				return;
			}
			if (opcode == Opcodes.INVOKEVIRTUAL && LOADER_BASES.containsKey(owner) && "loadClass".equals(name)
					&& "(Ljava/lang/String;)Ljava/lang/Class;".equals(descriptor)) {
				super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX_CLASS_LOADING, "sandboxedLoadClass",
						"(" + CLASS_LOADER_DESCRIPTOR + "Ljava/lang/String;)Ljava/lang/Class;", false);
				return;
			}

			// These calls throw when they run: a blocked call, a query utility
			// connection member, a static call into a system database class that is no
			// security question, and a call that turns on Jackson typing by class name,
			// whatever class it names, unless this class declares the method itself
			if (isBlockedCall(owner, name) || isQueryUtilConnectionMember(owner, name)
					|| (opcode == Opcodes.INVOKESTATIC && isRefusedSystemDatabaseCall(owner, name))
					|| (SandboxedJackson.BLOCKED_CALLS_ON_ANY_CLASS.contains(name)
							&& !declaresItself(owner, name, descriptor))) {
				blockCall(opcode, owner, name, descriptor);
				return;
			}

			// ------------------------------------------------------------------
			// System.exit and Runtime.halt throw, since one JVM serves every user.
			// ------------------------------------------------------------------
			if (opcode == Opcodes.INVOKESTATIC && "java/lang/System".equals(owner) && "exit".equals(name)) {
				super.visitInsn(Opcodes.POP); // pop the int status arg
				super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "blockExit", "()V", false);
				return;
			}
			if (opcode == Opcodes.INVOKEVIRTUAL && "java/lang/Runtime".equals(owner) && "halt".equals(name)) {
				super.visitInsn(Opcodes.POP); // pop the int status arg
				super.visitInsn(Opcodes.POP); // pop the Runtime instance
				super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "blockExit", "()V", false);
				return;
			}

			// ------------------------------------------------------------------
			// Class.forName goes to sandboxedForName, which checks the block list
			// and finds the class through the sandbox loader of the calling class.
			// It takes the name and the calling class, so the three-argument form
			// (String, boolean, ClassLoader) first drops its loader and its
			// initialize flag.
			// ------------------------------------------------------------------
			if (opcode == Opcodes.INVOKESTATIC && "java/lang/Class".equals(owner) && "forName".equals(name)) {
				if ("(Ljava/lang/String;ZLjava/lang/ClassLoader;)Ljava/lang/Class;".equals(descriptor)) {
					// Stack: [..., className(String), initialize(boolean), loader(ClassLoader)]
					super.visitInsn(Opcodes.POP); // pop the ClassLoader
					super.visitInsn(Opcodes.POP); // pop the boolean (initialize)
					// className is now on top - fall through to sandboxedForName
				}
				// Stack: [..., className(String)]
				super.visitLdcInsn(Type.getObjectType(this.className));
				super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX_CLASS_LOADING, "sandboxedForName",
						"(Ljava/lang/String;" + CLASS_DESCRIPTOR + ")Ljava/lang/Class;", false);
				return;
			}

			// ------------------------------------------------------------------
			// System.getenv returns null: the environment stays with the platform.
			// ------------------------------------------------------------------
			if (opcode == Opcodes.INVOKESTATIC && "java/lang/System".equals(owner) && "getenv".equals(name)) {
				if ("(Ljava/lang/String;)Ljava/lang/String;".equals(descriptor)) {
					super.visitInsn(Opcodes.POP); // discard the String key argument
				}
				// Both overloads return a reference - push null.
				super.visitInsn(Opcodes.ACONST_NULL);
				return;
			}

			// ------------------------------------------------------------------
			// System.getProperty goes through SandboxedJavaExecution, which answers
			// for its default set and any platform-registered properties.
			// System.getProperties returns null.
			// ------------------------------------------------------------------
			if (opcode == Opcodes.INVOKESTATIC && "java/lang/System".equals(owner) && "getProperty".equals(name)) {
				if ("(Ljava/lang/String;Ljava/lang/String;)Ljava/lang/String;".equals(descriptor)) {
					super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "sandboxedGetProperty",
							"(Ljava/lang/String;Ljava/lang/String;)Ljava/lang/String;", false);
				} else {
					super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "sandboxedGetProperty",
							"(Ljava/lang/String;)Ljava/lang/String;", false);
				}
				return;
			}
			if (opcode == Opcodes.INVOKESTATIC && "java/lang/System".equals(owner) && "getProperties".equals(name)) {
				super.visitInsn(Opcodes.ACONST_NULL);
				return;
			}

			// ------------------------------------------------------------------
			// System.setProperty, clearProperty and setProperties throw, since every
			// user of the JVM shares the system properties.
			// ------------------------------------------------------------------
			if (opcode == Opcodes.INVOKESTATIC && "java/lang/System".equals(owner)
					&& ("setProperty".equals(name) || "clearProperty".equals(name) || "setProperties".equals(name))) {
				for (Type argType : Type.getArgumentTypes(descriptor)) {
					super.visitInsn(argType.getSize() == 2 ? Opcodes.POP2 : Opcodes.POP);
				}
				super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "blockSystemMutation", "()V", false);
				// setProperty returns String, clearProperty returns String,
				// setProperties is void
				if (!descriptor.endsWith(")V")) {
					super.visitInsn(Opcodes.ACONST_NULL);
				}
				return;
			}

			// ------------------------------------------------------------------
			// Thread.getAllStackTraces returns null: the threads of the JVM serve
			// every user.
			// ------------------------------------------------------------------
			if (opcode == Opcodes.INVOKESTATIC && "java/lang/Thread".equals(owner)
					&& "getAllStackTraces".equals(name)) {
				super.visitInsn(Opcodes.ACONST_NULL);
				return;
			}

			// ------------------------------------------------------------------
			// Files.createSymbolicLink throws: the links in a user's folder are made
			// by the platform.
			// ------------------------------------------------------------------
			if (opcode == Opcodes.INVOKESTATIC && "java/nio/file/Files".equals(owner)
					&& "createSymbolicLink".equals(name)) {
				for (Type argType : Type.getArgumentTypes(descriptor)) {
					super.visitInsn(argType.getSize() == 2 ? Opcodes.POP2 : Opcodes.POP);
				}
				super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "blockSymlinkCreation", "()V", false);
				super.visitInsn(Opcodes.ACONST_NULL); // fake Path return (unreachable)
				return;
			}

			// ------------------------------------------------------------------
			// FileChannel.open throws: files are opened through the calls that follow
			// the path rule.
			// ------------------------------------------------------------------
			if (opcode == Opcodes.INVOKESTATIC && "java/nio/channels/FileChannel".equals(owner)
					&& "open".equals(name)) {
				for (Type argType : Type.getArgumentTypes(descriptor)) {
					super.visitInsn(argType.getSize() == 2 ? Opcodes.POP2 : Opcodes.POP);
				}
				super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "blockFileChannel", "()V", false);
				super.visitInsn(Opcodes.ACONST_NULL); // fake FileChannel return (unreachable)
				return;
			}

			// ------------------------------------------------------------------
			// URL.openStream and URL.openConnection throw: HTTP calls go through
			// HttpHelperUtility, which applies the request lists.
			// ------------------------------------------------------------------
			if (opcode == Opcodes.INVOKEVIRTUAL && "java/net/URL".equals(owner)
					&& ("openStream".equals(name) || "openConnection".equals(name))) {
				super.visitInsn(Opcodes.POP); // pop the URL instance
				super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "blockNetworkAccess", "()V", false);
				super.visitInsn(Opcodes.ACONST_NULL); // fake return (unreachable)
				return;
			}

			// ------------------------------------------------------------------
			// Redirect Paths.get(String, String...) through the sandbox.
			// ------------------------------------------------------------------
			if (opcode == Opcodes.INVOKESTATIC && "java/nio/file/Paths".equals(owner) && "get".equals(name)
					&& "(Ljava/lang/String;[Ljava/lang/String;)Ljava/nio/file/Path;".equals(descriptor)) {
				super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "pathsGet",
						"(Ljava/lang/String;[Ljava/lang/String;)Ljava/nio/file/Path;", false);
				return;
			}

			// ------------------------------------------------------------------
			// Redirect Path.of(String, String...) through the sandbox.
			// ------------------------------------------------------------------
			if (opcode == Opcodes.INVOKESTATIC && "java/nio/file/Path".equals(owner) && "of".equals(name)
					&& "(Ljava/lang/String;[Ljava/lang/String;)Ljava/nio/file/Path;".equals(descriptor)) {
				super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "pathOf",
						"(Ljava/lang/String;[Ljava/lang/String;)Ljava/nio/file/Path;", false);
				return;
			}

			// ------------------------------------------------------------------
			// The File methods that report a path answer as seen from the user's
			// folder: the parent of that folder is null, as it is at the root of a
			// file system.
			// ------------------------------------------------------------------
			if (opcode == Opcodes.INVOKEVIRTUAL && "java/io/File".equals(owner)) {
				if ("getParentFile".equals(name)) {
					super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "sandboxedGetParentFile",
							"(Ljava/io/File;)Ljava/io/File;", false);
					return;
				}
				if ("getParent".equals(name)) {
					super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "sandboxedGetParent",
							"(Ljava/io/File;)Ljava/lang/String;", false);
					return;
				}
				if ("getAbsolutePath".equals(name)) {
					super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "sandboxedGetAbsolutePath",
							"(Ljava/io/File;)Ljava/lang/String;", false);
					return;
				}
				if ("getCanonicalPath".equals(name)) {
					super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "sandboxedGetCanonicalPath",
							"(Ljava/io/File;)Ljava/lang/String;", false);
					return;
				}
				if ("toPath".equals(name)) {
					super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "sandboxedFileToPath",
							"(Ljava/io/File;)Ljava/nio/file/Path;", false);
					return;
				}
			}

			// ------------------------------------------------------------------
			// Block Runtime.exec - pop all args + instance, then throw.
			// ------------------------------------------------------------------
			if (opcode == Opcodes.INVOKEVIRTUAL && "java/lang/Runtime".equals(owner) && "exec".equals(name)) {
				// Pop the arguments right-to-left (top of stack first).
				for (Type argType : Type.getArgumentTypes(descriptor)) {
					super.visitInsn(argType.getSize() == 2 ? Opcodes.POP2 : Opcodes.POP);
				}
				super.visitInsn(Opcodes.POP); // pop the Runtime instance
				super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "blockRuntimeExec", "()V", false);
				super.visitInsn(Opcodes.ACONST_NULL); // fake Process return (unreachable)
				return;
			}

			// A setting read from RDF_Map and a properties file go through their
			// sandboxed versions, which keep the hidden settings and the path rule
			if (opcode == Opcodes.INVOKESTATIC && "prerna/util/Utility".equals(owner)) {
				if ("getDIHelperProperty".equals(name) && "(Ljava/lang/String;)Ljava/lang/String;".equals(descriptor)) {
					super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "sandboxedPlatformProperty",
							"(Ljava/lang/String;)Ljava/lang/String;", false);
					return;
				}
				if ("loadProperties".equals(name) && ("(Ljava/lang/String;)Ljava/util/Properties;".equals(descriptor)
						|| "(Ljava/io/File;)Ljava/util/Properties;".equals(descriptor))) {
					super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "sandboxedLoadProperties", descriptor, false);
					return;
				}
			}

			callKeepingResultInSandbox(opcode, owner, name, descriptor, itf);
		}

		/**
		 * With a call's arguments on the stack, puts the files and paths among them
		 * under the path rule before the call is written:
		 * <ul>
		 * <li>a {@code File} or {@code Path} argument of a call into the JDK, the
		 * platform or a shared library, which opens it outside the rewrite;</li>
		 * <li>the text argument of a call listed in
		 * {@link SemossClassLoader#PATH_TEXT_ARGUMENTS},
		 * {@link SemossClassLoader#PLATFORM_PATH_ARGUMENTS},
		 * {@link SemossClassLoader#ENGINE_PATH_ARGUMENTS} or
		 * {@link SemossClassLoader#JDBC_URL_ARGUMENTS};</li>
		 * <li>the file itself, for a {@code File} method that reads or changes the file
		 * system.</li>
		 * </ul>
		 * The arguments above the first one that needs it are moved into spare local
		 * variables and put back in order.
		 *
		 * @param opcode     how the call is made
		 * @param owner      the internal name of the class the call names
		 * @param name       the method
		 * @param descriptor the method's descriptor
		 */
		private void keepPathsInSandbox(int opcode, String owner, String name, String descriptor) {
			Type[] arguments = Type.getArgumentTypes(descriptor);
			// A File method that touches the file system checks the File it is called
			// on. A call into the JDK, the platform or a shared library checks its file,
			// path, URL and XML arguments, unless its class only works out paths from
			// them and the call is no such File method
			boolean onFile = FILE.equals(owner) && FILE_IO_METHODS.contains(name);
			// A call to a final method this class inherits follows the rules of the
			// platform class it extends
			String declaring = this.owner.callsInheritedFinalFileMethod(owner, name, descriptor) ? this.originalSuper
					: owner;
			boolean opensArguments = this.owner.isPlatformSide(declaring)
					&& (onFile || !PATH_ARITHMETIC_CLASSES.contains(declaring));
			Map<String, Integer> systemIds = SYSTEM_ID_ARGUMENTS.get(owner);
			int systemIdArgument = systemIds == null ? -1 : systemIds.getOrDefault(name + descriptor, -1);

			// Each argument gets its rule, if any, and first ends at the lowest
			// position that has one
			ValueRule[] rules = new ValueRule[arguments.length];
			int first = arguments.length;
			for (int i = arguments.length - 1; i >= 0; i--) {
				String type = arguments[i].getDescriptor();
				ValueRule pathText = pathTextRule(declaring, name, i, type);
				if (pathText != null) {
					rules[i] = pathText;
				} else if (i == systemIdArgument && STRING_DESCRIPTOR.equals(type)) {
					rules[i] = SYSTEM_ID_RULE;
				} else if (i == systemIdArgument && URL_DESCRIPTOR.equals(type)) {
					rules[i] = SYSTEM_URL_RULE;
				} else if (i == systemIdArgument && URI_DESCRIPTOR.equals(type)) {
					rules[i] = FILE_SYSTEM_URI_RULE;
				} else if (opensArguments) {
					rules[i] = ARGUMENT_RULES.get(type);
				}
				if (rules[i] != null) {
					first = i;
				}
			}
			// The object the call is made on needs a rule too when the call puts an XML
			// object or a JSON mapper to use, or is a File method that touches the file
			// system
			boolean onObject = opcode == Opcodes.INVOKEVIRTUAL || opcode == Opcodes.INVOKEINTERFACE;
			boolean xmlUse = onObject && XML_USES.getOrDefault(owner, Set.of()).contains(name);
			String mapperBase = onObject ? jsonMapperBase(owner) : null;
			String mapperGuard = mapperBase == null ? null : JSON_MAPPER_GUARDS.get(mapperBase);
			if (onObject && mapperBase == null) {
				mapperBase = jsonCodecUser(owner, name);
				mapperGuard = mapperBase == null ? null : SandboxedJackson.INTERNAL_NAME;
			}
			boolean onReceiver = xmlUse || mapperBase != null || (onFile && opcode == Opcodes.INVOKEVIRTUAL);
			if (first == arguments.length && !onReceiver) {
				return;
			}

			// The arguments above the first one with a rule are set aside in spare local
			// slots, or all of them when the object under them needs a rule. The last
			// argument is on top of the stack, so they are stored from the last
			int moved = onReceiver ? 0 : first + 1;
			int[] slots = new int[arguments.length];
			int slot = this.spareLocals;
			for (int i = moved; i < arguments.length; i++) {
				slots[i] = slot;
				slot += arguments[i].getSize();
			}
			for (int i = arguments.length - 1; i >= moved; i--) {
				super.visitVarInsn(arguments[i].getOpcode(Opcodes.ISTORE), slots[i]);
			}
			if (xmlUse) {
				String type = XML_USE_TYPES.getOrDefault(owner, owner);
				apply(new ValueRule(SANDBOX_XML, "hardened", "L" + type + ";"));
				// The sandbox method returns the type it takes, so the object is cast back
				// to the class the call names
				if (!type.equals(owner)) {
					super.visitTypeInsn(Opcodes.CHECKCAST, owner);
				}
			} else if (mapperBase != null) {
				apply(new ValueRule(mapperGuard, "guarded", "L" + mapperBase + ";"));
				if (!mapperBase.equals(owner)) {
					super.visitTypeInsn(Opcodes.CHECKCAST, owner);
				}
			} else {
				apply(onReceiver ? FILE_RULE : rules[first]);
			}
			// The arguments set aside go back in order, each under its rule
			for (int i = moved; i < arguments.length; i++) {
				super.visitVarInsn(arguments[i].getOpcode(Opcodes.ILOAD), slots[i]);
				if (rules[i] != null) {
					apply(rules[i]);
				}
			}
		}

		/**
		 * Swaps the value on top of the stack for the one a sandbox rule gives back.
		 *
		 * @param rule the rule for the value
		 */
		private void apply(ValueRule rule) {
			super.visitMethodInsn(Opcodes.INVOKESTATIC, rule.helper(), rule.method(),
					"(" + rule.type() + ")" + rule.type(), false);
		}

		/**
		 * Replaces a call with one that throws, taking the call's arguments off the
		 * stack and leaving what the call would have returned.
		 *
		 * @param opcode     how the call was made
		 * @param owner      the internal name of the class the call names
		 * @param name       the method
		 * @param descriptor the method's descriptor
		 */
		private void blockCall(int opcode, String owner, String name, String descriptor) {
			for (Type argType : Type.getArgumentTypes(descriptor)) {
				super.visitInsn(argType.getSize() == 2 ? Opcodes.POP2 : Opcodes.POP);
			}
			if (opcode != Opcodes.INVOKESTATIC) {
				super.visitInsn(Opcodes.POP);
			}
			super.visitLdcInsn(owner.substring(owner.lastIndexOf('/') + 1) + "." + name);
			super.visitMethodInsn(Opcodes.INVOKESTATIC, SANDBOX, "blockCall", "(Ljava/lang/String;)V", false);
			pushDefault(Type.getReturnType(descriptor));
		}

		/**
		 * Makes a method reference behave like the call it stands for. A reference to a
		 * call the sandbox would change, such as {@code File::delete},
		 * {@code Files::readString} or {@code System::loadLibrary}, is pointed at a
		 * method of this class that makes the call, and that method is rewritten like
		 * any other. Lambdas whose body is in the class itself pass, since the body is
		 * rewritten already.
		 */
		@Override
		public void visitInvokeDynamicInsn(String name, String descriptor, Handle bootstrapMethodHandle,
				Object... bootstrapMethodArguments) {
			refuseSandboxedConstant(bootstrapMethodHandle);
			Object[] arguments = bootstrapMethodArguments.clone();
			for (int i = 0; i < arguments.length; i++) {
				if (arguments[i] instanceof Handle handle) {
					refuseSandboxClass(handle.getOwner());
					if (this.owner.isRewritten(handle)) {
						arguments[i] = this.owner.throughRewrite(handle);
					}
					continue;
				}
				refuseSandboxedConstant(arguments[i]);
				refuseRewrittenConstant(arguments[i]);
			}
			super.visitInvokeDynamicInsn(name, descriptor, bootstrapMethodHandle, arguments);
		}

		/**
		 * Refuses a method handle constant that points at a call the sandbox would
		 * change if project code made it directly, since a handle runs the call as it
		 * is.
		 */
		@Override
		public void visitLdcInsn(Object value) {
			refuseSandboxedConstant(value);
			refuseRewrittenConstant(value);
			super.visitLdcInsn(value);
		}

		/**
		 * Throws when a constant is a method handle to a call the sandbox rewrites, or
		 * a dynamic constant built from one.
		 *
		 * @param constant a loaded constant or the argument of one
		 * @throws SecurityException when the constant points at a rewritten call
		 */
		private void refuseRewrittenConstant(Object constant) {
			if (constant instanceof Handle handle) {
				if (this.owner.isRewritten(handle)) {
					throw new SecurityException("A method handle to " + handle.getOwner().replace('/', '.') + "."
							+ handle.getName() + " is not permitted in project reactors; call it directly instead");
				}
			} else if (constant instanceof ConstantDynamic dynamic) {
				for (int i = 0; i < dynamic.getBootstrapMethodArgumentCount(); i++) {
					refuseRewrittenConstant(dynamic.getBootstrapMethodArgument(i));
				}
			}
		}

		/**
		 * Pushes the zero value of a return type, after a call that always throws, so
		 * the stack still matches what the original call left.
		 *
		 * @param returnType the replaced method's return type
		 */
		private void pushDefault(Type returnType) {
			switch (returnType.getSort()) {
			case Type.VOID:
				break;
			case Type.LONG:
				super.visitInsn(Opcodes.LCONST_0);
				break;
			case Type.FLOAT:
				super.visitInsn(Opcodes.FCONST_0);
				break;
			case Type.DOUBLE:
				super.visitInsn(Opcodes.DCONST_0);
				break;
			case Type.OBJECT:
			case Type.ARRAY:
				super.visitInsn(Opcodes.ACONST_NULL);
				break;
			default:
				super.visitInsn(Opcodes.ICONST_0);
				break;
			}
		}
	}

	/**
	 * True when a method handle points at a method the sandbox rewrites or refuses.
	 *
	 * @param handle a method handle constant
	 * @return true if a direct call to the method would be rewritten or refused
	 */
	private static boolean isSandboxedMember(Handle handle) {
		Set<String> members = SANDBOXED_MEMBERS.get(handle.getOwner());
		return (members != null && members.contains(handle.getName()))
				|| isBlockedCall(handle.getOwner(), handle.getName())
				|| (handle.getTag() == Opcodes.H_INVOKESTATIC
						&& isRefusedSystemDatabaseCall(handle.getOwner(), handle.getName()))
				|| isQueryUtilConnectionMember(handle.getOwner(), handle.getName())
				|| SandboxedJackson.BLOCKED_CALLS_ON_ANY_CLASS.contains(handle.getName());
	}

	/**
	 * True for a call that reads an RDBMS engine's credentials from its query
	 * utility, or changes where the engine connects.
	 *
	 * @param owner the internal name of the class the call names
	 * @param name  the method
	 * @return true if the call is one project code cannot make
	 */
	private static boolean isQueryUtilConnectionMember(String owner, String name) {
		return owner.startsWith(QUERY_UTIL_PACKAGE) && QUERY_UTIL_CONNECTION_MEMBERS.contains(name);
	}

	/**
	 * Throws when a constant is a method handle to a sandboxed method, or a dynamic
	 * constant built from one.
	 *
	 * @param constant a bootstrap argument or loaded constant
	 * @throws SecurityException when the constant points at a sandboxed method
	 */
	private static void refuseSandboxedConstant(Object constant) {
		if (constant instanceof Handle handle) {
			refuseSandboxClass(handle.getOwner());
			if (isSandboxedMember(handle)) {
				throw new SecurityException("A method reference to " + handle.getOwner().replace('/', '.') + "."
						+ handle.getName() + " is not permitted in project reactors; call it directly instead");
			}
		} else if (constant instanceof ConstantDynamic dynamic) {
			refuseSandboxedConstant(dynamic.getBootstrapMethod());
			for (int i = 0; i < dynamic.getBootstrapMethodArgumentCount(); i++) {
				refuseSandboxedConstant(dynamic.getBootstrapMethodArgument(i));
			}
		}
	}

	/**
	 * Throws when a project class names one of the classes that make up the
	 * sandbox.
	 *
	 * @param internalName the internal name of a class a project class uses, or
	 *                     null
	 * @throws SecurityException when the class is a sandbox class
	 */
	private static void refuseSandboxClass(String internalName) {
		if (internalName == null) {
			return;
		}
		int nested = internalName.indexOf('$');
		String outer = nested < 0 ? internalName : internalName.substring(0, nested);
		if (SANDBOX_CLASSES.contains(outer)) {
			throw new SecurityException(outer.replace('/', '.') + " is not permitted in project reactors");
		}
	}

}
