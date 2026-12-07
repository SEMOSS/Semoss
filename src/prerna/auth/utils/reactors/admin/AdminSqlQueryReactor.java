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
package prerna.auth.utils.reactors.admin;

import java.sql.SQLFeatureNotSupportedException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import net.sf.jsqlparser.parser.CCJSqlParserUtil;
import net.sf.jsqlparser.statement.DescribeStatement;
import net.sf.jsqlparser.statement.ExplainStatement;
import net.sf.jsqlparser.statement.ShowColumnsStatement;
import net.sf.jsqlparser.statement.ShowStatement;
import net.sf.jsqlparser.statement.Statement;
import net.sf.jsqlparser.statement.delete.Delete;
import net.sf.jsqlparser.statement.insert.Insert;
import net.sf.jsqlparser.statement.select.Select;
import net.sf.jsqlparser.statement.show.ShowIndexStatement;
import net.sf.jsqlparser.statement.show.ShowTablesStatement;
import net.sf.jsqlparser.statement.update.Update;
import prerna.auth.utils.SecurityAdminUtils;
import prerna.cluster.util.ClusterUtil;
import prerna.engine.api.IDatabaseEngine;
import prerna.engine.api.IRDBMSEngine;
import prerna.engine.api.SqlTransactionException;
import prerna.engine.api.SqlTransactionResult;
import prerna.engine.impl.pipeline.PipelineInvocationHandler;
import prerna.query.parsers.SqlScriptSplitter;
import prerna.query.querystruct.AbstractQueryStruct;
import prerna.query.querystruct.HardSelectQueryStruct;
import prerna.reactor.AbstractReactor;
import prerna.reactor.ReactorDefinition;
import prerna.sablecc2.om.NounStore;
import prerna.sablecc2.om.PixelDataType;
import prerna.sablecc2.om.PixelOperationType;
import prerna.sablecc2.om.ReactorKeysEnum;
import prerna.sablecc2.om.execptions.SemossPixelException;
import prerna.sablecc2.om.nounmeta.NounMetadata;
import prerna.sablecc2.om.task.BasicIteratorTask;
import prerna.sablecc2.om.task.ITask;
import prerna.usertracking.DatabaseWriteAudit;
import prerna.util.EngineSyncUtility;
import prerna.util.SystemEngineRegistry;
import prerna.util.Utility;

/**
 * Admin version of SqlQueryReactor: checks only that the user is an admin, and
 * runs every kind of SQL (SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, DROP)
 * on any database, system databases included. A query of one statement returns
 * its rows or the result of its write. A script of several statements returns
 * one entry per statement, and with transaction=true a script runs in one
 * transaction that commits once, both in the shapes SqlQueryReactor returns.
 */
public class AdminSqlQueryReactor extends AbstractReactor {

	private static final Logger classLogger = LogManager.getLogger(AdminSqlQueryReactor.class);

	private static final int DEFAULT_LIMIT = 500;
	private static final int MAX_LIMIT = 1_000_000;
	/** The limit that returns every row, past the maximum */
	private static final int ALL_ROWS = -1;
	private static final String COMMIT_KEY = "commit";

	/** The first words of the statements that start, end or mark a transaction */
	private static final Set<String> TRANSACTION_CONTROL = Set.of("BEGIN", "START", "COMMIT", "END", "ROLLBACK",
			"ABORT", "SAVEPOINT", "RELEASE", "XA");
	/** The settings a SET statement changes that commit or end the transaction */
	private static final Set<String> TRANSACTION_SETTINGS = Set.of("TRANSACTION", "AUTOCOMMIT",
			"IMPLICIT_TRANSACTIONS");
	/**
	 * The scopes a SET statement can name before its setting, as in SET SESSION
	 * autocommit
	 */
	private static final Set<String> SETTING_SCOPES = Set.of("SESSION", "GLOBAL", "LOCAL");
	/** The engine method a script in one transaction runs through */
	private static final String TRANSACTION_METHOD = "executeInTransaction";
	/** The engine methods the statements of a script run through one at a time */
	private static final List<String> PER_STATEMENT_METHODS = List.of("execQuery", "insertData", "removeData");

	private enum QueryType {
		SELECT, INSERT, UPDATE, DELETE, OTHER
	}

	public AdminSqlQueryReactor() {
		this.keysToGet = new String[] { ReactorKeysEnum.QUERY_KEY.getKey(), ReactorKeysEnum.DATABASE.getKey(),
				ReactorKeysEnum.LIMIT.getKey(), COMMIT_KEY, ReactorKeysEnum.TRANSACTION.getKey(),
				ReactorKeysEnum.TIMEOUT.getKey() };
		this.keyRequired = new int[] { 1, 1, 0, 0, 0, 0 };
	}

	@Override
	public NounMetadata execute() {
		SecurityAdminUtils adminUtils = SecurityAdminUtils.getInstance(this.insight.getUser());
		if (adminUtils == null) {
			throw new IllegalArgumentException("User must be an admin to perform this function");
		}

		organizeKeys();
		String sqlQuery = this.keyValue.get(this.keysToGet[0]);
		String databaseId = this.keyValue.get(this.keysToGet[1]);
		String limitStr = this.keyValue.get(this.keysToGet[2]);
		String commitStr = this.keyValue.get(this.keysToGet[3]);
		boolean oneTransaction = parseFlag(this.keyValue.get(ReactorKeysEnum.TRANSACTION.getKey()));
		Integer timeoutSeconds = parseTimeout(this.keyValue.get(ReactorKeysEnum.TIMEOUT.getKey()));

		if (sqlQuery == null || sqlQuery.trim().isEmpty()) {
			throw new SemossPixelException("SQL query cannot be empty");
		}

		if (databaseId == null || databaseId.trim().isEmpty()) {
			throw new SemossPixelException("Database id is required");
		}

		if (timeoutSeconds != null && !oneTransaction) {
			throw new SemossPixelException("The timeout is only used with transaction=true");
		}

		if (oneTransaction) {
			return executeInOneTransaction(sqlQuery, databaseId, timeoutSeconds, parseLimit(limitStr));
		}

		List<SqlScriptSplitter.Statement> statements = splitScript(sqlQuery);
		try {
			// Text the splitter could not split comes back empty and runs below as
			// one statement, as submitted
			if (statements.size() > 1) {
				return executeScript(statements, databaseId, limitStr, commitStr);
			}
			// one statement runs as submitted and returns its rows or its write's result
			QueryType queryType = detectQueryType(sqlQuery);
			classLogger.info("Admin SQL Query type detected: {}", queryType);
			NounMetadata result = delegateToAppropriateReactor(sqlQuery, databaseId, queryType, limitStr, commitStr);
			if (queryType != QueryType.SELECT) {
				pushFileBasedEngine(loadEngine(databaseId), result);
			}
			return result;
		} catch (Exception e) {
			classLogger.error("Unable to process the admin SQL query request.", e);
			throw new SemossPixelException("Error executing admin SQL query: " + e.getMessage());
		}
	}

	/**
	 * Splits the query into its statements. Text the splitter cannot split, such as
	 * a SQL-standard function body ({@code BEGIN ATOMIC ... END}), runs as one
	 * statement, as submitted, and the database reads it.
	 *
	 * @param sqlQuery the query as submitted
	 * @return the statements in order, or an empty list when the text runs as one
	 *         statement
	 */
	private static List<SqlScriptSplitter.Statement> splitScript(String sqlQuery) {
		try {
			return SqlScriptSplitter.split(sqlQuery);
		} catch (IllegalArgumentException e) {
			classLogger.warn("Could not split the admin SQL query into statements, running it as one statement: {}",
					e.getMessage());
			return List.of();
		}
	}

	/**
	 * Detect SQL statement type using JSQLParser
	 */
	private QueryType detectQueryType(String sql) {
		try {
			Statement statement = CCJSqlParserUtil.parse(sql);

			if (statement instanceof Select || statement instanceof ShowStatement
					|| statement instanceof ShowColumnsStatement || statement instanceof ShowTablesStatement
					|| statement instanceof ShowIndexStatement || statement instanceof DescribeStatement
					|| statement instanceof ExplainStatement) {
				return QueryType.SELECT;
			} else if (statement instanceof Insert) {
				return QueryType.INSERT;
			} else if (statement instanceof Update) {
				return QueryType.UPDATE;
			} else if (statement instanceof Delete) {
				return QueryType.DELETE;
			} else {
				// For CREATE, ALTER, DROP, etc.
				return QueryType.OTHER;
			}
		} catch (Exception e) {
			classLogger.warn("Could not parse SQL statement, using keyword fallback: {}", e.getMessage());
			return detectQueryTypeFromKeyword(sql);
		}
	}

	/**
	 * Fallback when parser fails for dialect-specific read-only queries.
	 */
	private QueryType detectQueryTypeFromKeyword(String sql) {
		if (sql == null) {
			return QueryType.OTHER;
		}

		String normalizedSql = sql.trim().toLowerCase(Locale.ROOT);
		if (normalizedSql.startsWith("select ") || normalizedSql.equals("select") || normalizedSql.startsWith("with ")
				|| normalizedSql.equals("with") || normalizedSql.startsWith("show ") || normalizedSql.equals("show")
				|| normalizedSql.startsWith("describe ") || normalizedSql.equals("describe")
				|| normalizedSql.startsWith("desc ") || normalizedSql.equals("desc")
				|| normalizedSql.startsWith("explain ") || normalizedSql.equals("explain")) {
			return QueryType.SELECT;
		}

		return QueryType.OTHER;
	}

	/**
	 * 
	 * @param sqlQuery
	 * @param databaseId
	 * @param queryType
	 * @param limitStr
	 * @param commitStr
	 * @return
	 */
	private NounMetadata delegateToAppropriateReactor(String sqlQuery, String databaseId, QueryType queryType,
			String limitStr, String commitStr) {

		if (queryType == QueryType.SELECT) {
			return executeSelectQuery(sqlQuery, databaseId, limitStr);
		} else {
			return executeModificationQuery(sqlQuery, databaseId, commitStr);
		}
	}

	/**
	 * Runs a script of several statements in order, each committing on its own. A
	 * failed statement stops the script, and the statements after it are returned
	 * as SKIPPED. Each entry holds the statement's number, its text as submitted,
	 * its route (READ or WRITE), its status and its time to run, then the rows it
	 * read, up to the limit, a message for a write, or the error. A file-based
	 * database is pushed to cloud storage once, after the last statement that ran,
	 * when a write committed.
	 *
	 * @param statements the script's statements, in order
	 * @param databaseId the database the script runs on
	 * @param limitStr   the most rows to return from each statement that reads
	 * @param commitStr  the commit flag passed to each write
	 * @return one entry per statement, as a vector
	 */
	private NounMetadata executeScript(List<SqlScriptSplitter.Statement> statements, String databaseId, String limitStr,
			String commitStr) {
		// a database that cannot be loaded fails the request before any statement runs
		IDatabaseEngine engine = loadEngine(databaseId);
		List<QueryType> queryTypes = new ArrayList<>(statements.size());
		for (SqlScriptSplitter.Statement statement : statements) {
			QueryType queryType = detectQueryType(statement.body());
			classLogger.info("Admin SQL Query type detected: {}", queryType);
			queryTypes.add(queryType);
		}

		List<Map<String, Object>> results = new ArrayList<>(statements.size());
		int committedWrites = 0;
		for (int index = 0; index < statements.size(); index++) {
			SqlScriptSplitter.Statement statement = statements.get(index);
			QueryType queryType = queryTypes.get(index);
			long startedAt = System.nanoTime();
			try {
				results.add(
						runScriptStatement(index, statement, queryType, databaseId, limitStr, commitStr, startedAt));
				// Every statement that is not a read counts as a committed write
				if (queryType != QueryType.SELECT) {
					committedWrites++;
				}
			} catch (Exception e) {
				classLogger.error("Statement {} of the admin SQL script failed on database {}", index + 1, databaseId,
						e);
				Map<String, Object> error = statementResult(index, statement, queryType, "ERROR",
						elapsedMillis(startedAt));
				error.put("type", "ERROR");
				error.put("message", e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage());
				results.add(error);
				for (int skipped = index + 1; skipped < statements.size(); skipped++) {
					Map<String, Object> skippedResult = statementResult(skipped, statements.get(skipped),
							queryTypes.get(skipped), "SKIPPED", 0);
					skippedResult.put("type", "SKIPPED");
					skippedResult.put("message", "Not executed because an earlier statement failed");
					results.add(skippedResult);
				}
				break;
			}
		}
		NounMetadata noun = new NounMetadata(results, PixelDataType.VECTOR, PixelOperationType.VECTOR);
		if (committedWrites > 0) {
			pushFileBasedEngine(engine, noun);
		}
		return noun;
	}

	/**
	 * Runs one statement of a script, without its terminating semicolon, and
	 * returns its entry: a TABLE of the rows a read returned, up to the limit, or a
	 * MESSAGE for a write.
	 *
	 * @param index      the statement's position in the script, from 0
	 * @param statement  the statement
	 * @param queryType  the statement's type
	 * @param databaseId the database the script runs on
	 * @param limitStr   the most rows to return from a read
	 * @param commitStr  the commit flag passed to a write
	 * @param startedAt  the {@link System#nanoTime()} the statement started at
	 * @return the statement's entry
	 * @throws Exception when the statement fails or its rows cannot be read
	 */
	private Map<String, Object> runScriptStatement(int index, SqlScriptSplitter.Statement statement,
			QueryType queryType, String databaseId, String limitStr, String commitStr, long startedAt)
			throws Exception {
		if (queryType != QueryType.SELECT) {
			executeModificationQuery(statement.body(), databaseId, commitStr);
			Map<String, Object> result = statementResult(index, statement, queryType, "SUCCESS",
					elapsedMillis(startedAt));
			result.put("type", "MESSAGE");
			result.put("message", "Statement executed successfully");
			return result;
		}

		Object value = executeSelectQuery(statement.body(), databaseId, limitStr).getValue();
		if (!(value instanceof ITask)) {
			throw new IllegalStateException("The read statement did not return a query task");
		}
		try (ITask task = (ITask) value) {
			Object rows = task.collect(false).get("data");
			Map<String, Object> result = statementResult(index, statement, queryType, "SUCCESS",
					elapsedMillis(startedAt));
			result.put("type", "TABLE");
			result.put("output", rows);
			return result;
		}
	}

	/**
	 * Starts a statement's entry with the fields every entry holds.
	 *
	 * @param index     the statement's position in the script, from 0
	 * @param statement the statement
	 * @param queryType the statement's type, which gives its route
	 * @param status    SUCCESS, ERROR or SKIPPED
	 * @param timeToRun the milliseconds the statement ran for
	 * @return the entry, in insertion order
	 */
	private static Map<String, Object> statementResult(int index, SqlScriptSplitter.Statement statement,
			QueryType queryType, String status, long timeToRun) {
		Map<String, Object> result = new LinkedHashMap<>();
		result.put("statement", index + 1);
		result.put("query", statement.text());
		result.put("route", queryType == QueryType.SELECT ? "READ" : "WRITE");
		result.put("status", status);
		result.put("timeToRun", timeToRun);
		return result;
	}

	private static long elapsedMillis(long startedAt) {
		return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt);
	}

	/**
	 * Runs a script in one transaction that commits once, so a failing statement
	 * leaves none of the script's changes in the database. Nothing runs when a
	 * statement controls the transaction itself, or when the database's guardrails
	 * check its statements one at a time but not scripts. A script with a write is
	 * recorded as one admin write event. A file-based database is locked while the
	 * script runs and is pushed to cloud storage after a write, so no other change
	 * or cloud sync touches its files in between.
	 *
	 * @param sqlQuery       the script as submitted
	 * @param databaseId     the database the script runs on
	 * @param timeoutSeconds the time limit for the whole script, or null for none
	 * @param maxRows        the most rows to keep from each statement that returns
	 *                       rows
	 * @return the outcome, its message and one entry per statement
	 */
	private NounMetadata executeInOneTransaction(String sqlQuery, String databaseId, Integer timeoutSeconds,
			int maxRows) {
		IDatabaseEngine database = loadEngine(databaseId);
		if (!(database instanceof IRDBMSEngine)) {
			throw new SemossPixelException("The database is not a RDBMS engine that accepts SQL");
		}
		IRDBMSEngine engine = (IRDBMSEngine) database;

		List<SqlScriptSplitter.Statement> statements;
		try {
			statements = SqlScriptSplitter.split(sqlQuery);
		} catch (IllegalArgumentException e) {
			throw new SemossPixelException("Unable to split the SQL into statements: " + e.getMessage());
		}
		if (statements.isEmpty()) {
			throw new SemossPixelException("SQL query does not contain an executable statement");
		}
		List<QueryType> queryTypes = new ArrayList<>(statements.size());
		for (int index = 0; index < statements.size(); index++) {
			SqlScriptSplitter.Statement statement = statements.get(index);
			String conflict = transactionConflict(statement.leadingWords());
			if (conflict != null) {
				throw new SemossPixelException(
						"Statement " + (index + 1) + " cannot run in one transaction because it " + conflict);
			}
			queryTypes.add(detectQueryType(statement.body()));
		}
		requireTransactionGuardrails(engine);

		if (!engine.holdsFileLocks()) {
			return runOneTransaction(sqlQuery, engine, statements, queryTypes, timeoutSeconds, maxRows);
		}
		// the engine's monitor, which a file-based insert also holds, so file writes go
		// one at a time; and its sync lock, so no push, pull or copy reads or replaces
		// its files until this change is pushed
		synchronized (engine) {
			ReentrantLock syncLock = EngineSyncUtility.getEngineLock(engine.getEngineId());
			syncLock.lock();
			try {
				return runOneTransaction(sqlQuery, engine, statements, queryTypes, timeoutSeconds, maxRows);
			} finally {
				syncLock.unlock();
			}
		}
	}

	/**
	 * Why a statement cannot run in the script's one transaction, read from its
	 * first words. Only statements that start, end or mark a transaction are
	 * refused here. On a database that commits data definition as soon as it runs,
	 * the engine refuses a script of more than one statement with any statement
	 * that does not only read or change rows. A statement the database itself will
	 * not run inside a transaction fails when it runs, and the script rolls back.
	 *
	 * @param words the statement's first words outside quotes and comments, in
	 *              upper case
	 * @return the reason, worded to follow "because it", or null when it can run
	 */
	private static String transactionConflict(List<String> words) {
		if (words.isEmpty()) {
			return null;
		}
		String first = words.get(0);
		String second = words.size() > 1 ? words.get(1) : "";
		String third = words.size() > 2 ? words.get(2) : "";
		boolean setsTransaction = "SET".equals(first) && (TRANSACTION_SETTINGS.contains(second)
				|| (SETTING_SCOPES.contains(second) && "AUTOCOMMIT".equals(third)));
		if (TRANSACTION_CONTROL.contains(first) || setsTransaction
				|| ("PREPARE".equals(first) && "TRANSACTION".equals(second))
				|| ("SAVE".equals(first) && ("TRAN".equals(second) || "TRANSACTION".equals(second)))) {
			return "controls the transaction itself";
		}
		return null;
	}

	/**
	 * Refuses a script in one transaction on a database whose guardrails check its
	 * SQL statement by statement but have no pipeline for scripts, so a script
	 * never runs what its statements could not run one at a time.
	 *
	 * @param engine the database's engine
	 */
	private static void requireTransactionGuardrails(IRDBMSEngine engine) {
		if (PipelineInvocationHandler.guardsMethod(engine, TRANSACTION_METHOD)) {
			return;
		}
		for (String method : PER_STATEMENT_METHODS) {
			if (PipelineInvocationHandler.guardsMethod(engine, method)) {
				throw new SemossPixelException("This database's guardrails check SQL statements run one at a time "
						+ "but not scripts run in one transaction. Ask its owner to add an " + TRANSACTION_METHOD
						+ " entry to its pipeline, or run the script without transaction=true");
			}
		}
	}

	/**
	 * Runs the checked statements in one transaction. A script with a write records
	 * the write and pushes a file-based engine whose commit happened, or may have;
	 * a script of reads does neither.
	 */
	private NounMetadata runOneTransaction(String sqlQuery, IRDBMSEngine engine,
			List<SqlScriptSplitter.Statement> statements, List<QueryType> queryTypes, Integer timeoutSeconds,
			int maxRows) {
		boolean writes = queryTypes.stream().anyMatch(queryType -> queryType != QueryType.SELECT);
		List<String> texts = new ArrayList<>(statements.size());
		for (SqlScriptSplitter.Statement statement : statements) {
			texts.add(statement.text());
		}
		SqlTransactionResult result;
		try {
			result = engine.executeInTransaction(texts, timeoutSeconds == null ? 0 : timeoutSeconds, maxRows);
		} catch (SqlTransactionException e) {
			result = e.getResult();
		} catch (SQLFeatureNotSupportedException e) {
			// nothing ran: the database cannot run this script in one transaction, such as
			// one with a statement the database can commit as soon as it runs
			String message = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
			if (writes) {
				recordNotRun(sqlQuery, engine, statements.size(), message, timeoutSeconds);
			}
			throw new SemossPixelException(
					"The SQL script did not run: " + message + ". Run it without transaction=true instead");
		} catch (Exception e) {
			// nothing ran: a guardrail blocked the script, or no connection could be opened
			classLogger.error("The admin SQL script did not run on database {}", engine.getEngineId(), e);
			String message = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
			if (writes) {
				recordNotRun(sqlQuery, engine, statements.size(), message, timeoutSeconds);
			}
			throw new SemossPixelException("The SQL script did not run: " + message);
		}

		if (writes) {
			DatabaseWriteAudit.recordAsAdmin(this.insight, engine,
					new DatabaseWriteAudit.Write(getPixelName(), DatabaseWriteAudit.Transaction.ONE_TRANSACTION,
							statements.size(), result.getRanCount(), result.getFailedStatement(),
							auditOutcome(result.getOutcome()), sqlQuery, result.getMessage(), timeoutSeconds));
		}
		NounMetadata noun = toTransactionResult(statements, queryTypes, result);
		if (writes && result.getOutcome() != SqlTransactionResult.Outcome.ROLLED_BACK) {
			// a commit that happened, or may have, leaves files to push
			pushFileBasedEngine(engine, noun);
		}
		return noun;
	}

	/**
	 * Records a one-transaction script with a write, none of whose statements ran
	 */
	private void recordNotRun(String sqlQuery, IRDBMSEngine engine, int statementCount, String message,
			Integer timeoutSeconds) {
		DatabaseWriteAudit.recordAsAdmin(this.insight, engine,
				new DatabaseWriteAudit.Write(getPixelName(), DatabaseWriteAudit.Transaction.ONE_TRANSACTION,
						statementCount, 0, null, DatabaseWriteAudit.Outcome.ROLLED_BACK, sqlQuery, message,
						timeoutSeconds));
	}

	private static DatabaseWriteAudit.Outcome auditOutcome(SqlTransactionResult.Outcome outcome) {
		return switch (outcome) {
		case COMMITTED -> DatabaseWriteAudit.Outcome.COMMITTED;
		case ROLLED_BACK -> DatabaseWriteAudit.Outcome.ROLLED_BACK;
		case UNKNOWN -> DatabaseWriteAudit.Outcome.UNKNOWN;
		};
	}

	/**
	 * The result of a one-transaction script: its {@code outcome} (COMMITTED,
	 * ROLLED_BACK or UNKNOWN), a {@code message} saying what the transaction left
	 * in the database, and its {@code statements}, one entry each in the shape a
	 * script without transaction=true returns. A statement whose rows were kept is
	 * a TABLE entry, rolled back or not, with {@code hasMoreRows} saying whether
	 * rows were left out. The message is also an additional return, as a success or
	 * error message.
	 */
	private static NounMetadata toTransactionResult(List<SqlScriptSplitter.Statement> statements,
			List<QueryType> queryTypes, SqlTransactionResult result) {
		List<Map<String, Object>> results = new ArrayList<>(statements.size());
		for (SqlTransactionResult.StatementResult statementResult : result.getStatements()) {
			// The result numbers its statements from 1
			int index = statementResult.getStatement() - 1;
			Map<String, Object> entry = statementResult(index, statements.get(index), queryTypes.get(index),
					statementResult.getStatus().name(), statementResult.getTimeToRun());
			switch (statementResult.getStatus()) {
			case SUCCESS -> putRowsOrMessage(entry, statementResult, "Statement executed successfully");
			case ROLLED_BACK -> putRowsOrMessage(entry, statementResult,
					"Statement executed, then rolled back because the transaction did not commit");
			case ERROR -> {
				entry.put("type", "ERROR");
				entry.put("message", statementResult.getMessage());
			}
			case SKIPPED -> {
				entry.put("type", "SKIPPED");
				entry.put("message", "Not executed because an earlier statement failed");
			}
			}
			if (statementResult.getUpdateCount() != null) {
				entry.put("updateCount", statementResult.getUpdateCount());
			}
			if (statementResult.getSqlState() != null) {
				entry.put("sqlState", statementResult.getSqlState());
			}
			results.add(entry);
		}

		String message = switch (result.getOutcome()) {
		case COMMITTED -> "All " + statements.size() + " statements ran and were committed in one transaction";
		case ROLLED_BACK -> result.getMessage() + ". The transaction was rolled back, so no changes were kept";
		case UNKNOWN -> result.getMessage() + ". Check the database before running the script again";
		};
		Map<String, Object> output = new LinkedHashMap<>();
		output.put("outcome", result.getOutcome().name());
		output.put("message", message);
		output.put("statements", results);
		NounMetadata noun = new NounMetadata(output, PixelDataType.MAP);
		noun.addAdditionalReturn(result.getOutcome() == SqlTransactionResult.Outcome.COMMITTED
				? NounMetadata.getSuccessNounMessage(message)
				: NounMetadata.getErrorNounMessage(message));
		return noun;
	}

	/**
	 * Fills in a statement that ran: a table of the rows kept from it, or the
	 * message when no rows were kept.
	 */
	private static void putRowsOrMessage(Map<String, Object> entry, SqlTransactionResult.StatementResult result,
			String message) {
		if (result.getRows() == null) {
			entry.put("type", "MESSAGE");
			entry.put("message", message);
			return;
		}
		Map<String, Object> output = new LinkedHashMap<>();
		output.put("headers", result.getHeaders());
		output.put("values", result.getRows());
		entry.put("type", "TABLE");
		entry.put("output", output);
		entry.put("hasMoreRows", result.hasMoreRows());
	}

	/**
	 * For select, create task and return it directly, much like the collect reactor
	 * 
	 * @param sqlQuery
	 * @param databaseId
	 * @param limitStr
	 * @return
	 */
	private NounMetadata executeSelectQuery(String sqlQuery, String databaseId, String limitStr) {
		try {
			HardSelectQueryStruct qs = getQs(sqlQuery, databaseId);
			// set limit if provided
			int limit = parseLimit(limitStr);
			BasicIteratorTask task = new BasicIteratorTask(qs);
			task.setNumCollect(limit);
			task.setCollectLimit(limit);
			this.insight.addQueriedDatabases(databaseId);
			return new NounMetadata(task, PixelDataType.FORMATTED_DATA_SET);
		} catch (Exception e) {
			classLogger.error("Unable to execute the admin SELECT query.", e);
			throw new SemossPixelException("Error executing SELECT query: " + e.getMessage());
		}
	}

	/**
	 * 
	 * @param sqlQuery
	 * @param databaseId
	 * @param commitStr
	 * @return
	 */
	private NounMetadata executeModificationQuery(String sqlQuery, String databaseId, String commitStr) {
		try {
			HardSelectQueryStruct qs = getQs(sqlQuery, databaseId);
			// default to false if not provided
			boolean commit = commitStr != null && !commitStr.trim().isEmpty() && Boolean.parseBoolean(commitStr.trim());

			NounStore execQueryNounStore = new NounStore("ExecQuery");
			execQueryNounStore.makeGenRowStruct(PixelDataType.QUERY_STRUCT.getKey())
					.add(new NounMetadata(qs, PixelDataType.QUERY_STRUCT));
			execQueryNounStore.makeGenRowStruct("commit").add(new NounMetadata(commit, PixelDataType.BOOLEAN));

			// AdminExecQueryReactor runs the raw SQL on the engine and records the
			// write in the admin audit
			AdminExecQueryReactor execReactor = new AdminExecQueryReactor();
			execReactor.setInsight(this.insight);
			execReactor.setNounStore(execQueryNounStore);

			return execReactor.execute();
		} catch (Exception e) {
			classLogger.error("Unable to execute the admin data-modification query.", e);
			throw new SemossPixelException("Error executing modification query: " + e.getMessage());
		}
	}

	/**
	 * 
	 * @param sqlQuery
	 * @param databaseId
	 * @return
	 */
	private HardSelectQueryStruct getQs(String sqlQuery, String databaseId) {
		IDatabaseEngine engine = loadEngine(databaseId);

		// Create HardSelectQueryStruct for raw SQL
		HardSelectQueryStruct qs = new HardSelectQueryStruct();
		qs.setEngineId(databaseId);
		qs.setEngine(engine);
		qs.setQuery(sqlQuery);
		qs.setQsType(AbstractQueryStruct.QUERY_STRUCT_TYPE.RAW_ENGINE_QUERY);
		return qs;
	}

	/**
	 * Loads the database a query runs on: a system database from the registry, any
	 * other database through Utility.
	 *
	 * @param databaseId the database id
	 * @return the database's engine
	 * @throws SemossPixelException when the database is not found or cannot be
	 *                              loaded
	 */
	private static IDatabaseEngine loadEngine(String databaseId) {
		IDatabaseEngine engine = null;
		if (SystemEngineRegistry.isSystemEngine(databaseId)) {
			engine = SystemEngineRegistry.getSystemEngine(databaseId);
		} else {
			engine = Utility.getDatabase(databaseId);
		}
		if (engine == null) {
			throw new SemossPixelException("Database with ID '" + databaseId + "' not found or could not be loaded");
		}
		return engine;
	}

	/**
	 * Pushes the engine to cloud storage when it keeps its data in its own folder.
	 * A system database is not an engine in cloud storage, so it is never pushed.
	 * The SQL already committed, so a failed push is reported as a warning on the
	 * result rather than as a failed request.
	 *
	 * @param engine the database the SQL changed
	 * @param result the result to add a warning to when the push fails
	 */
	private static void pushFileBasedEngine(IDatabaseEngine engine, NounMetadata result) {
		if (!engine.holdsFileLocks() || SystemEngineRegistry.isSystemEngine(engine.getEngineId())) {
			return;
		}
		try {
			ClusterUtil.pushEngine(engine.getEngineId());
		} catch (Exception e) {
			classLogger.error("Failed to push database {} to cloud storage after its admin SQL write",
					engine.getEngineId(), e);
			result.addAdditionalReturn(NounMetadata.getWarningNounMessage(
					"The changes were saved, but the database could not be pushed to cloud storage: "
							+ e.getMessage()));
		}
	}

	/**
	 * Reads the most rows a statement returns: the default when none is given, it
	 * is not a number or it is 0 or below, and at most the maximum. A limit of -1
	 * is kept, which the select's task and a script in one transaction read as
	 * every row.
	 *
	 * @param limitStr the limit as given, or null
	 * @return the limit to use
	 */
	private int parseLimit(String limitStr) {
		int limit = DEFAULT_LIMIT; // default

		if (limitStr != null && !limitStr.trim().isEmpty()) {
			try {
				limit = Integer.parseInt(limitStr.trim());

				if (limit == ALL_ROWS) {
					return ALL_ROWS;
				} else if (limit <= 0) {
					classLogger.warn("Non-positive limit value: {}, using default {}", limit, DEFAULT_LIMIT);
					limit = DEFAULT_LIMIT;
				} else if (limit > MAX_LIMIT) {
					classLogger.warn("Limit value {} exceeds maximum {}, using maximum", limit, MAX_LIMIT);
					limit = MAX_LIMIT;
				}

			} catch (NumberFormatException e) {
				classLogger.warn("Invalid limit value: {}, using default {}", limitStr, DEFAULT_LIMIT);
			}
		}

		return limit;
	}

	private static boolean parseFlag(String value) {
		return value != null && Boolean.parseBoolean(value.trim());
	}

	/**
	 * The script's time limit.
	 *
	 * @param timeoutStr the timeout key's value
	 * @return the seconds, or null when no timeout was given
	 * @throws SemossPixelException when the value is not a positive whole number
	 */
	private static Integer parseTimeout(String timeoutStr) {
		if (timeoutStr == null || timeoutStr.isBlank()) {
			return null;
		}
		double seconds;
		try {
			// pixel numbers can arrive as decimals, such as 60.0
			seconds = Double.parseDouble(timeoutStr.trim());
		} catch (NumberFormatException e) {
			seconds = -1;
		}
		if (seconds < 1 || seconds > Integer.MAX_VALUE || seconds != Math.rint(seconds)) {
			throw new SemossPixelException("The timeout must be a positive whole number of seconds");
		}
		return (int) seconds;
	}

	@Override
	public ReactorDefinition getReactorDefinition() {
		return super.getReactorDefinition().description("""
				Admin Only: Runs one or more SQL statements on any database, system databases included, \
				without permission checks. One statement returns its rows or the result of its write. A \
				script of several statements, separated by semicolons, runs them in order, each committing \
				on its own, and returns one entry per statement: its number, query, route (READ or WRITE), \
				status (SUCCESS, ERROR or SKIPPED), time to run, and the rows it read or a message. A failed \
				statement stops the script, and the statements after it are SKIPPED. With transaction=true \
				the script runs in one transaction that commits once.""")
				.key(COMMIT_KEY, key -> key.type(Boolean.class).description("""
						A true or false flag sent with statements that change data; false when not given. It is \
						not used with transaction=true, which commits the whole script once."""))
				.key(ReactorKeysEnum.LIMIT, key -> key.type(Integer.class).description("""
						The most rows returned from each statement that reads rows, or kept from each statement \
						with transaction=true: 500 when not given."""))
				.key(ReactorKeysEnum.TRANSACTION, key -> key.type(Boolean.class).description("""
						When true, runs every statement in one transaction that commits once, so a failing \
						statement leaves none of the script's changes. Returns the outcome (COMMITTED, \
						ROLLED_BACK or UNKNOWN), a message and each statement's result, with up to limit rows \
						from each statement that returns rows. A database that commits DDL as soon as it runs, \
						such as H2, MySQL or Oracle, refuses a script of more than one statement with any \
						statement that is not a query or an insert, update, delete or merge, such as CREATE \
						TABLE, LOCK TABLES or CALL, before anything runs."""))
				.key(ReactorKeysEnum.TIMEOUT, key -> key.type(Integer.class).description(
						"Seconds the whole script may run with transaction=true; when reached, the script is rolled back"));
	}

}
