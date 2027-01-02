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
package prerna.engine.impl.rdbms;

import java.io.IOException;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.Vector;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.h2.tools.DeleteDbFiles;

import com.google.common.cache.CacheBuilder;
import com.zaxxer.hikari.HikariDataSource;

import prerna.auth.AccessToken;
import prerna.auth.User;
import prerna.engine.api.IConstructWrapper;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.IRawSelectWrapper;
import prerna.engine.api.ISelectWrapper;
import prerna.engine.impl.AbstractDatabaseEngine;
import prerna.engine.impl.CaseInsensitiveProperties;
import prerna.engine.impl.rdf.RDFFileRDF4JEngine;
import prerna.om.ThreadStore;
import prerna.query.interpreters.IQueryInterpreter;
import prerna.rdf.engine.wrappers.RDBMSSelectCheater;
import prerna.rdf.engine.wrappers.RDBMSSelectWrapper;
import prerna.rdf.engine.wrappers.RawRDBMSSelectWrapper;
import prerna.security.SecretRedactor;
import prerna.util.Constants;
import prerna.util.EngineUtility;
import prerna.util.Utility;
import prerna.util.sql.AbstractSqlQueryUtil;
import prerna.util.sql.RdbmsTypeEnum;

/**
 * A relational database that stands for several databases and picks one of them
 * for each user. Each of these databases is called a context. A lookup query
 * finds the context of a user, and every call runs on the context of the user
 * of the current thread.
 * <p>
 * The settings of all contexts are in one SMSS file, told apart by a prefix.
 * {@code CONNECTIONS_TO_FILL} lists the prefixes, for example {@code 1,2}, and
 * every setting of context 1 then starts with {@code 1_}. The settings that
 * start with {@code SETUP_} are for the database that the lookup query runs on.
 */
public class MultiRDBMSNativeEngine extends AbstractDatabaseEngine implements IRDBMSEngine {

	private static final Logger classLogger = LogManager.getLogger(MultiRDBMSNativeEngine.class);

	/**
	 * The setting for the context of a user that the lookup query does not find.
	 */
	public static final String DEFAULT_CONTEXT_KEY = "DEFAULT_CONTEXT";
	/**
	 * The setting that lists the prefixes of the contexts, separated by commas.
	 */
	public static final String CONNECTIONS_TO_FILL = "CONNECTIONS_TO_FILL";
	/**
	 * The prefix of the settings of the database that the lookup query runs on.
	 */
	public static final String SETUP_PREFIX = "SETUP_";
	/**
	 * The setting for the lookup query, which has one ? for the id of the user.
	 */
	public static final String SETUP_QUERY_KEY = "SETUP_QUERY";

	private String defaultContext = null;
	private String setupQuery = null;
	/**
	 * The settings of the database that the lookup query runs on, without prefix.
	 */
	private Properties contextProperties = new Properties();
	/** The database that the lookup query runs on. */
	private RDBMSNativeEngine contextEngine = null;

	// schema1 : connectionurl1/schema1 - snowflake
	// schema2 : connectionurl1/schema2 - teradata
	// schema3 : connectionurl2/schema3 - mysql
	/** The settings of each context without their prefix, by that prefix. */
	private Map<String, Properties> contextToProperties = new HashMap<>();
	/** The open database of each context, by the prefix of its settings. */
	private Map<String, RDBMSNativeEngine> contextToConnectionMap = new HashMap<>();

	/**
	 * The context of each user id. An entry is looked up again after 10 minutes.
	 */
	private ConcurrentMap<String, Object> lruCache = null;

	/**
	 * Sorts the settings by their prefix, opens the database that the lookup query
	 * runs on, and opens the database of each context.
	 */
	@Override
	protected void openEngine(CaseInsensitiveProperties smssProp) throws Exception {
		SecretRedactor.recordSecrets(smssProp.getProperty(Constants.ENGINE), smssProp);
		this.setupQuery = smssProp.getProperty(SETUP_QUERY_KEY);
		if (this.setupQuery == null) {
			throw new NullPointerException("Could not find the user defined query to determine the engine context");
		}

		// a user that the lookup query does not find gets this context. The setting is
		// optional
		this.defaultContext = smssProp.getProperty(DEFAULT_CONTEXT_KEY);

		this.contextProperties = getSettingsWithPrefix(this.smssProp, SETUP_PREFIX);
		this.contextToProperties = getContextSettings(this.smssProp);

		// load in the SETUP engine
		this.contextEngine = new RDBMSNativeEngine();
		this.contextEngine.setBasic(true);
		this.contextEngine.open(contextProperties);

		// load all the other engines
		for (String contextName : this.contextToProperties.keySet()) {
			Properties thisSmssProps = this.contextToProperties.get(contextName);
			RDBMSNativeEngine engine = new RDBMSNativeEngine();
			// set the OWL for each engine
			engine.setBaseDataEngine(this.baseDataEngine);
			engine.open(thisSmssProps);
			this.contextToConnectionMap.put(contextName, engine);
		}

		// startup a least recently used cache
		this.lruCache = CacheBuilder.newBuilder().maximumSize(100L).expireAfterWrite(10L, TimeUnit.MINUTES)
				.<String, Object>build().asMap();
	}

	/**
	 * Splits the settings of an engine into those of its contexts.
	 *
	 * @param smssProp the settings of the whole engine
	 * @return the settings of each context without their prefix, by that prefix. A
	 *         prefix that no setting starts with is left out
	 */
	public static Map<String, Properties> getContextSettings(CaseInsensitiveProperties smssProp) {
		Map<String, Properties> contexts = new HashMap<>();
		// this will contain something like 1,2, for settings that start with 1_ and 2_
		for (String prefix : smssProp.getProperty(CONNECTIONS_TO_FILL).split(",")) {
			Properties settings = getSettingsWithPrefix(smssProp, prefix + "_");
			if (!settings.isEmpty()) {
				contexts.put(prefix, settings);
			}
		}
		return contexts;
	}

	/**
	 * Copies the settings whose names start with a prefix, and leaves the prefix
	 * out of the names.
	 *
	 * @param smssProp the settings of the whole engine
	 * @param prefix   the start of the names
	 * @return the settings, empty when no name starts with the prefix
	 */
	public static Properties getSettingsWithPrefix(CaseInsensitiveProperties smssProp, String prefix) {
		Properties settings = new Properties();
		for (Object key : smssProp.keySet()) {
			if (key.toString().startsWith(prefix)) {
				settings.put(key.toString().substring(prefix.length()), smssProp.get(key));
			}
		}
		return settings;
	}

	/**
	 * Finds the database for the user of the current thread.
	 *
	 * @return the database, or null when no context has the name that was found for
	 *         the user
	 */
	public RDBMSNativeEngine getContext() {
		User user = ThreadStore.getUser();
		return lookUpContext(user);
	}

	/**
	 * Finds the database for a user. The lookup query gives the name of the context
	 * in its first column, and the default context is used when it gives none. The
	 * context is then cached by the id of the user. A user without any context is
	 * refused with an {@link IllegalArgumentException}.
	 *
	 * @param user the signed in user
	 * @return the database, or null when no context has the name that was found
	 */
	public RDBMSNativeEngine lookUpContext(User user) {
		AccessToken token = user.getAccessToken(user.getPrimaryLogin());
		String userId = token.getId();

		// first see if in the cache
		Object contextLookup = this.lruCache.get(userId);

		if (contextLookup == null) {
			// threads that share this access token wait here, so one lookup fills the cache
			// for all of them
			synchronized (token) {
				// try again in case a previous thread went through and pulled
				// the context for this user object
				contextLookup = this.lruCache.get(userId);
				if (contextLookup == null) {
					PreparedStatement ps = null;
					ResultSet rs = null;
					try {
						// use the setup query that was provided in the smss
						ps = contextEngine.getPreparedStatement(this.setupQuery);
						// it should have one ? to fill in with the userid
						ps.setString(1, userId);
						rs = ps.executeQuery();
						if (rs.next()) {
							contextLookup = rs.getObject(1);
						}
					} catch (SQLException e) {
						classLogger.error("Failed to look up the context of user {}", Utility.cleanLogString(userId),
								e);
					} finally {
						try {
							if (rs != null) {
								rs.close();
							}
						} catch (SQLException e) {
							classLogger.error("Failed to close the result set of the context lookup", e);
						}
						try {
							if (ps != null) {
								ps.close();
							}
						} catch (SQLException e) {
							classLogger.error("Failed to close the statement of the context lookup", e);
						}
					}

					// if nothing defined - do we have a default?
					if (contextLookup == null) {
						contextLookup = this.defaultContext;
						classLogger.info("User {} is using the default context {}", Utility.cleanLogString(userId),
								contextLookup);
					}

					// now store in the cache for next time used
					if (contextLookup != null) {
						this.lruCache.put(userId, contextLookup);
					}
				}
			}
		}

		// neither the lookup query nor the settings have a context for this user
		if (contextLookup == null) {
			classLogger.info("User {} does not have any context defined", Utility.cleanLogString(userId));
			throw new IllegalArgumentException("User has not been provisioned to any context for this app");
		}
		classLogger.info("User {} is running with context {}", Utility.cleanLogString(userId), contextLookup);

		// give the context that was found
		return this.contextToConnectionMap.get(contextLookup);
	}

	/**
	 * Gets the SQL helper of the current user's database.
	 */
	@Override
	public AbstractSqlQueryUtil getQueryUtil() {
		return getContext().getQueryUtil();
	}

	/**
	 * Gets the database name of the current user's database.
	 */
	@Override
	public String getDatabase() {
		return getContext().getDatabase();
	}

	/**
	 * Gets the schema of the current user's database.
	 */
	@Override
	public String getSchema() {
		return getContext().getSchema();
	}

	/**
	 * Gets the connection pool of the current user's database, or null when it has
	 * none.
	 */
	@Override
	public HikariDataSource getDataSource() {
		return getContext().getDataSource();
	}

	/**
	 * Gets a connection to the current user's database.
	 */
	@Override
	public Connection getConnection() throws SQLException {
		return getContext().getConnection();
	}

	/**
	 * Runs a write on the current user's database.
	 */
	@Override
	public void insertData(String query) throws SQLException {
		getContext().insertData(query);
	}

	/**
	 * Returns the type of a relational database, which every context has.
	 */
	@Override
	public DATABASE_TYPE getDatabaseType() {
		return IDatabaseEngine.DATABASE_TYPE.RDBMS;
	}

	/**
	 * Creates a wrapper that reads the rows of a SQL query. It is the same for
	 * every context.
	 */
	@Override
	public IRawSelectWrapper createRawSelectWrapper() {
		return new RawRDBMSSelectWrapper();
	}

	/**
	 * Creates a wrapper that reads a SQL query as statements with a value for each
	 * column. It is the same for every context.
	 *
	 * @deprecated use {@link #createRawSelectWrapper()}
	 */
	@Deprecated
	@Override
	public ISelectWrapper createSelectWrapper() {
		return new RDBMSSelectWrapper();
	}

	/**
	 * Creates a wrapper that reads the first three columns of a SQL query as a
	 * subject, predicate and object. It is the same for every context.
	 *
	 * @deprecated use {@link #createRawSelectWrapper()}
	 */
	@Deprecated
	@Override
	public IConstructWrapper createSelectAsConstructWrapper() {
		return new RDBMSSelectCheater();
	}

	/**
	 * Lists the values of a column in the current user's database.
	 */
	@Override
	public Vector<Object> getEntityOfType(String type) {
		return getContext().getEntityOfType(type);
	}

	/**
	 * Runs a select query on the current user's database.
	 */
	@Override
	public Map<String, Object> execQuery(String query) throws SQLException {
		return getContext().execQuery(query);
	}

	/**
	 * Checks whether the current user's database is connected.
	 */
	@Override
	public boolean isConnected() {
		return getContext().isConnected();
	}

	/**
	 * Says whether the current user's database takes its connections from a pool.
	 */
	@Override
	public boolean isConnectionPooling() {
		return getContext().isConnectionPooling();
	}

	/**
	 * Closes the OWL, the database that the lookup query runs on and the database
	 * of every context. A database that fails to close is logged, and the others
	 * are still closed.
	 */
	@Override
	public void close() throws IOException {
		super.close();
		// close the setup engine
		try {
			this.contextEngine.close();
		} catch (Exception e) {
			classLogger.error("Failed to close the setup engine of {}", this.engineId, e);
		}
		// close for all the engines we have
		for (String key : this.contextToConnectionMap.keySet()) {
			RDBMSNativeEngine contextE = this.contextToConnectionMap.get(key);
			try {
				contextE.close();
			} catch (Exception e) {
				classLogger.error("Failed to close context {} of engine {}", key, this.engineId, e);
			}
		}
	}

	/**
	 * Runs a delete on the current user's database.
	 */
	@Override
	public void removeData(String query) throws SQLException {
		getContext().removeData(query);
	}

	/**
	 * Commits on the current user's database.
	 */
	@Override
	public void commit() {
		getContext().commit();
	}

	/**
	 * Closes every database and deletes the files of this engine, with any H2
	 * database file among them. A failure to close is logged, and the files are
	 * still deleted.
	 */
	@Override
	public void delete() {
		classLogger.debug("Deleting the Multi RDBMS engine {}", this.engineName);
		try {
			close();
			// see if any h2 files are here...
			String path = EngineUtility.getSpecificEngineBaseFolder(getCatalogType(), this.engineId, this.engineName);
			DeleteDbFiles.execute(path, "database", false);
		} catch (Exception e) {
			classLogger.error("Failed to close engine {} and delete its H2 files", this.engineId, e);
		}

		// clean up remaining files
		super.delete();
	}

	/**
	 * Sets the engine that holds the OWL, for this engine and for the database of
	 * every context.
	 */
	@Override
	public void setBaseDataEngine(RDFFileRDF4JEngine eng) {
		super.setBaseDataEngine(eng);
		// also set for all the inner ones
		for (String contextName : this.contextToConnectionMap.keySet()) {
			RDBMSNativeEngine engine = this.contextToConnectionMap.get(contextName);
			engine.setBaseDataEngine(this.baseDataEngine);
		}
	}

	/**
	 * Gets the kind of the current user's database, such as H2 or MySQL.
	 */
	@Override
	public RdbmsTypeEnum getDbType() {
		return getContext().getDbType();
	}

	/**
	 * Sets whether the current user's database commits each statement on its own.
	 */
	@Override
	public void setAutoCommit(boolean autoCommit) {
		getContext().setAutoCommit(autoCommit);
	}

	/**
	 * Creates the insert statement for a table on the current user's database.
	 */
	@Override
	public java.sql.PreparedStatement bulkInsertPreparedStatement(Object[] args) throws SQLException {
		return getContext().bulkInsertPreparedStatement(args);
	}

	/**
	 * Prepares a SQL statement on the current user's database.
	 */
	@Override
	public java.sql.PreparedStatement getPreparedStatement(String sql) throws SQLException {
		return getContext().getPreparedStatement(sql);
	}

	/**
	 * Gets the metadata that the driver has about the current user's database.
	 */
	@Override
	public DatabaseMetaData getConnectionMetadata() {
		return getContext().getConnectionMetadata();
	}

	/**
	 * Creates an interpreter that turns a query structure into the SQL of the
	 * current user's database.
	 */
	@Override
	public IQueryInterpreter getQueryInterpreter() {
		return getContext().getQueryInterpreter();
	}

	/**
	 * Gets the connection URL of the current user's database.
	 */
	@Override
	public String getConnectionUrl() {
		return getContext().getConnectionUrl();
	}

	/**
	 * Returns false, whatever kinds of database the contexts have.
	 */
	@Override
	public boolean holdsFileLocks() {
		return false;
	}

	/**
	 * Creates an empty CLOB with the current user's database.
	 */
	@Override
	public Clob createClob(Connection connection) throws SQLException {
		return getContext().createClob(connection);
	}

	/**
	 * Sets the SQL helper of the current user's database.
	 */
	@Override
	public void setQueryUtil(AbstractSqlQueryUtil queryUtil) {
		getContext().setQueryUtil(queryUtil);
	}

	/**
	 * Sets the connection of the current user's database.
	 */
	@Override
	public void setConnection(Connection conn) {
		getContext().setConnection(conn);
	}

	/**
	 * Closes the connection pool of the current user's database. The other contexts
	 * keep theirs.
	 */
	@Override
	public void closeDataSource() {
		getContext().closeDataSource();
	}
}
