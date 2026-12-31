package sqala.jdbc

import sqala.ast.expr.SqlExpr
import sqala.ast.limit.{SqlFetch, SqlFetchMode, SqlFetchUnit, SqlLimit}
import sqala.ast.statement.{SqlQuery, SqlStatement}
import sqala.dynamic.dsl.Query as DynamicQuery
import sqala.jdbc.dialect.JdbcDialect
import sqala.static.compiler.{PrimaryKeyQueryCompiler, QueryCompiler}
import sqala.static.dsl.statement.dml.{Delete, Insert, Update}
import sqala.static.dsl.statement.query.Query

import java.sql.{Connection, Savepoint}
import javax.sql.DataSource
import scala.compiletime.summonFrom
import scala.deriving.Mirror
import scala.language.dynamics
import scala.util.NotGiven

/**
 * JDBC execution context wrapping a `DataSource` and `Dialect`.
 * Provides typed methods for executing DML statements, fetching
 * query results, pagination, transaction control.
 */
final class JdbcContext(
    private[sqala] val dataSource: DataSource,
    private[sqala] val dialect: JdbcDialect,
    private[sqala] val standardEscapeStrings: Boolean
) extends Dynamic:
    /**
     * Generates the SQL string and bound parameters for a query AST using
     * the configured dialect and string escaping mode.
     *
     * The returned parameter array matches the `?` placeholders in the SQL
     * string, in order.
     */
    private def renderQuery(query: SqlQuery): (String, Array[JdbcArg[?]]) =
        val printer = dialect.printer(standardEscapeStrings)
        printer.printQuery(query)
        printer.sql -> printer.args

    /**
     * Generates the SQL string and bound parameters for a DML statement AST
     * using the configured dialect and string escaping mode.
     *
     * The returned parameter array matches the `?` placeholders in the SQL
     * string, in order.
     */
    private def renderStatement(statement: SqlStatement): (String, Array[JdbcArg[?]]) =
        val printer = dialect.printer(standardEscapeStrings)
        printer.printStatement(statement)
        printer.sql -> printer.args

    /**
     * Obtains a connection and executes a handler. The context determines
     * whether the connection is borrowed from the pool and released
     * afterwards, or reused from the current transaction.
     */
    private def execute[T](handler: Connection => T)(using ec: JdbcExecutionContext): T =
        ec.withConnection(this)(handler)

    /**
     * Logs and executes a DML statement, returning the affected
     * row count.
     */
    private def executeDml(sql: String, args: Array[JdbcArg[?]])(using ec: JdbcExecutionContext, l: Logger): Int =
        execute(c => jdbcExec(c, sql, args))

    /**
     * Executes a static `insert` statement and returns the affected
     * row count.
     *
     * {{{
     * db.execute(insert[User](u => (u.id, u.name)).values((1, "Alice")))
     * }}}
     */
    inline def execute[T](inline insert: Insert[T])(using
        ec: JdbcExecutionContext,
        l: Logger
    ): Int =
        val compiled = QueryCompiler.compile(insert)
        val (sql, args) = renderStatement(compiled.statement)
        executeDml(sql, args)

    /**
     * Executes a static `update` statement and returns the affected
     * row count.
     *
     * {{{
     * db.execute(update[User].set(u => u.name := "Bob").where(u => u.id == 1))
     * }}}
     */
    inline def execute[T <: Product](inline update: Update[T])(using
        ec: JdbcExecutionContext,
        l: Logger
    ): Int =
        val compiled = QueryCompiler.compile(update)
        val (sql, args) = renderStatement(compiled.statement)
        executeDml(sql, args)

    /**
     * Executes a static `delete` statement and returns the affected
     * row count.
     *
     * {{{
     * db.execute(delete[User].where(u => u.id == 1))
     * }}}
     */
    inline def execute[T <: Product](inline delete: Delete[T])(using
        ec: JdbcExecutionContext,
        l: Logger
    ): Int =
        val compiled = QueryCompiler.compile(delete)
        val (sql, args) = renderStatement(compiled.statement)
        executeDml(sql, args)

    /**
     * Executes a native SQL DML statement and returns the affected
     * row count.
     *
     * {{{
     * db.execute(sql"DELETE FROM user WHERE id = $id")
     * }}}
     */
    def execute(nativeSql: NativeSql)(using JdbcExecutionContext, Logger): Int =
        executeDml(nativeSql.sql, nativeSql.args)

    /**
     * Inserts a single entity and returns the affected row count.
     * Auto-increment columns are automatically excluded.
     *
     * {{{
     * db.insert(User(1, "Alice"))
     * }}}
     */
    inline def insert[A <: Product](entity: A)(using
        ec: JdbcExecutionContext,
        m: Mirror.ProductOf[A],
        l: Logger
    ): Int =
        val statement = JdbcEntityDml.insertStatement[A](entity)
        val (sql, args) = renderStatement(statement)
        executeDml(sql, args)

    /**
     * Batch-inserts a sequence of entities and returns the total
     * affected row count.
     *
     * {{{
     * db.insertBatch(List(User(1, "Alice"), User(2, "Bob")))
     * }}}
     */
    inline def insertBatch[A <: Product](entities: Seq[A])(using
        ec: JdbcExecutionContext,
        m: Mirror.ProductOf[A],
        l: Logger
    ): Int =
        val statement = JdbcEntityDml.insertBatchStatement[A](entities)
        val (sql, args) = renderStatement(statement)
        executeDml(sql, args)

    /**
     * Inserts a single entity and returns the entity with
     * auto-generated primary key fields populated.
     *
     * {{{
     * db.insertAndReturn(User(0, "Alice"))
     * }}}
     */
    inline def insertAndReturn[A <: Product](entity: A)(using
        ec: JdbcExecutionContext,
        m: Mirror.ProductOf[A],
        l: Logger
    ): A =
        val statement = JdbcEntityDml.insertStatement[A](entity)
        val (sql, args) = renderStatement(statement)
        val id = execute(c => jdbcExecReturnKey(c, sql, args)).head
        Insert.bindGeneratedPrimaryKey[A](id, entity)

    /**
     * Updates an entity by primary key. Primary key fields form
     * the `WHERE` clause; remaining fields become `SET` assignments.
     * When `skipNone` is `true`, fields with `None` values are
     * omitted from the update.
     *
     * {{{
     * db.update(user, skipNone = true)
     * }}}
     */
    inline def update[A <: Product](
        entity: A,
        skipNone: Boolean = false
    )(using
        ec: JdbcExecutionContext,
        m: Mirror.ProductOf[A],
        l: Logger
    ): Int =
        JdbcEntityDml.updateStatement[A](entity, skipNone) match
            case None => 0
            case Some(statement) =>
                val (sql, args) = renderStatement(statement)
                executeDml(sql, args)

    /**
     * Upserts an entity by primary key. Inserts if the key does
     * not exist, updates otherwise.
     *
     * {{{
     * db.save(user)
     * }}}
     */
    inline def save[A <: Product](
        entity: A
    )(using
        ec: JdbcExecutionContext,
        m: Mirror.ProductOf[A],
        l: Logger
    ): Int =
        val statement = JdbcEntityDml.upsertStatement[A](entity)
        val (sql, args) = renderStatement(statement)
        executeDml(sql, args)

    /**
     * Deletes a single row by primary key.
     *
     * {{{
     * db.deleteByPrimaryKey[User](1)
     * }}}
     */
    def deleteByPrimaryKey[T](using
        ec: JdbcExecutionContext,
        fp: PrimaryKeyQueryCompiler[T],
        l: Logger
    )(primaryKey: fp.Args): Int =
        val tree = fp.createDeleteTree(primaryKey :: Nil, false)
        val (sql, args) = renderStatement(tree)
        executeDml(sql, args)

    /**
     * Deletes multiple rows by primary keys.
     *
     * {{{
     * db.deleteByPrimaryKeys[User](List(1, 2, 3))
     * }}}
     */
    def deleteByPrimaryKeys[T](using
        ec: JdbcExecutionContext,
        fp: PrimaryKeyQueryCompiler[T],
        l: Logger
    )(primaryKeys: Seq[fp.Args]): Int =
        val tree = fp.createDeleteTree(primaryKeys, false)
        val (sql, args) = renderStatement(tree)
        executeDml(sql, args)

    /**
     * Finds a single row by primary key.
     *
     * {{{
     * db.findByPrimaryKey[User](1)
     * }}}
     */
    def findByPrimaryKey[T](using
        ec: JdbcExecutionContext,
        fp: PrimaryKeyQueryCompiler[T],
        d: JdbcDecoder[T],
        l: Logger
    )(primaryKey: fp.Args): Option[T] =
        val tree = fp.createQueryTree(primaryKey :: Nil, false)
        val (sql, args) = renderQuery(tree)
        execute(c => jdbcQuery(c, sql, args)).headOption

    /**
     * Fetches multiple rows by primary keys.
     *
     * {{{
     * db.fetchByPrimaryKeys[User](List(1, 2, 3))
     * }}}
     */
    def fetchByPrimaryKeys[T](using
        ec: JdbcExecutionContext,
        fp: PrimaryKeyQueryCompiler[T],
        d: JdbcDecoder[T],
        l: Logger
    )(primaryKeys: Seq[fp.Args]): List[T] =
        val tree = fp.createQueryTree(primaryKeys, false)
        val (sql, args) = renderQuery(tree)
        execute(c => jdbcQuery(c, sql, args))

    /**
     * Executes a query derived from the called method name at compile
     * time. The name grammar and argument rules are documented on
     * `Repository`; operations without conditions take `(())`.
     *
     * {{{
     * db.fetchByAgeAndName[User](30, "Alice")
     * db.countByAgeGreaterThan[User](18)
     * }}}
     */
    inline def applyDynamic[T](name: String)(using
        ec: JdbcExecutionContext,
        r: Repository[T, name.type],
        d: JdbcDecoder[T],
        l: Logger
    )(args: r.Args): r.R =
        r.run(this, args)

    /**
     * Fetches a typed query result using an explicit decoder.
     *
     * {{{
     * db.fetchTo[User](from[User])
     * }}}
     */
    inline def fetchTo[T](inline query: Query[?])(using
        ec: JdbcExecutionContext,
        d: JdbcDecoder[T],
        l: Logger
    ): List[T] =
        fetchCompiled[T](QueryCompiler.compileAny(query))

    private def fetchCompiled[T](query: Query[?])(using
        ec: JdbcExecutionContext,
        d: JdbcDecoder[T],
        l: Logger
    ): List[T] =
        val (sql, args) = renderQuery(query.query)
        execute(c => jdbcQuery(c, sql, args))

    /**
     * Fetches a dynamically built query result using an explicit decoder.
     *
     * {{{
     * db.fetchTo[User](query)
     * }}}
     */
    def fetchTo[T](query: DynamicQuery)(using
        ec: JdbcExecutionContext,
        d: JdbcDecoder[T],
        l: Logger
    ): List[T] =
        val (sql, args) = renderQuery(query.tree)
        execute(c => jdbcQuery(c, sql, args))

    /**
     * Fetches a dynamically built query result as `List[Map[String, Any]]`.
     *
     * {{{
     * db.fetchToMap(query)
     * }}}
     */
    def fetchToMap(query: DynamicQuery)(using ec: JdbcExecutionContext, l: Logger): List[Map[String, Any]] =
        val (sql, args) = renderQuery(query.tree)
        execute(c => jdbcQueryToMap(c, sql, args))

    /**
     * Fetches a static query result with automatic result type
     * derivation. The return type is derived from the query
     * projection at compile time.
     *
     * {{{
     * db.fetch(from[User].map(u => (name = u.name)))
     * }}}
     */
    inline def fetch[T](inline query: Query[T])(using
        ec: JdbcExecutionContext,
        d: JdbcDecoder[T],
        l: Logger
    ): List[T] =
        fetchCompiled[T](QueryCompiler.compile[T](query))

    /**
     * Fetches a native SQL query result using an explicit decoder.
     *
     * {{{
     * db.fetchTo[User](sql"SELECT * FROM user WHERE id = $id")
     * }}}
     */
    def fetchTo[T](nativeSql: NativeSql)(using
        ec: JdbcExecutionContext,
        d: JdbcDecoder[T],
        l: Logger
    ): List[T] =
        execute(c => jdbcQuery(c, nativeSql.sql, nativeSql.args))

    /**
     * Fetches a native SQL query result as `List[Map[String, Any]]`.
     *
     * {{{
     * db.fetchToMap(sql"SELECT * FROM user")
     * }}}
     */
    def fetchToMap(nativeSql: NativeSql)(using ec: JdbcExecutionContext, l: Logger): List[Map[String, Any]] =
        execute(c => jdbcQueryToMap(c, nativeSql.sql, nativeSql.args))

    /**
     * Paginates a query result using an explicit decoder.
     *
     * {{{
     * db.pageTo[User](from[User], pageSize = 10, pageNo = 1)
     * }}}
     */
    inline def pageTo[T](
        inline query: Query[?],
        pageSize: Int,
        pageNo: Int,
        returnCount: Boolean = true
    )(using
        ec: JdbcExecutionContext,
        d: JdbcDecoder[T],
        l: Logger
    ): Page[T] =
        pageCompiled[T](QueryCompiler.compileAny(query), pageSize, pageNo, returnCount)

    private def pageCompiled[T](
        query: Query[?],
        pageSize: Int,
        pageNo: Int,
        returnCount: Boolean
    )(using
        ec: JdbcExecutionContext,
        d: JdbcDecoder[T],
        l: Logger
    ): Page[T] =
        execute: c =>
            val data =
                if pageSize == 0 then
                    Nil
                else
                    val offset = if pageNo <= 1 then 0 else pageSize * (pageNo - 1)
                    val (sql, args) = renderQuery(pageDataAst(query.query, offset, pageSize))
                    jdbcQuery[T](c, sql, args)
            val count =
                if returnCount then
                    val sizeQuery = QueryCompiler.runtimeCount(query)
                    val (sql, args) = renderQuery(sizeQuery.query)
                    jdbcQuery[Long](c, sql, args).head
                else
                    0L
            val total =
                if count == 0 || pageSize == 0 then
                    0
                else if count % pageSize == 0 then
                    (count / pageSize).toInt
                else
                    (count / pageSize + 1).toInt
            Page(total, count, pageSize, pageNo, data)

    /**
     * Paginates a static query result with automatic result type
     * derivation.
     *
     * {{{
     * db.page(from[User].map(u => (name = u.name)), pageSize = 10, pageNo = 1)
     * }}}
     */
    inline def page[T](
        inline query: Query[T],
        pageSize: Int,
        pageNo: Int,
        returnCount: Boolean = true
    )(using
        ec: JdbcExecutionContext,
        d: JdbcDecoder[T],
        l: Logger
    ): Page[T] =
        pageCompiled[T](QueryCompiler.compile[T](query), pageSize, pageNo, returnCount)

    /**
     * Finds the first row from a query using an explicit decoder.
     *
     * {{{
     * db.findTo[User](from[User].filter(u => u.id == 1))
     * }}}
     */
    inline def findTo[T](inline query: Query[?])(using
        ec: JdbcExecutionContext,
        d: JdbcDecoder[T],
        l: Logger
    ): Option[T] =
        findCompiled[T](QueryCompiler.compileAny(query))

    private def findCompiled[T](query: Query[?])(using
        ec: JdbcExecutionContext,
        d: JdbcDecoder[T],
        l: Logger
    ): Option[T] =
        val (sql, args) = renderQuery(pageDataAst(query.query, 0, 1))
        execute(c => jdbcQuery(c, sql, args)).headOption

    /**
     * Finds the first row from a static query with automatic
     * result type derivation.
     *
     * {{{
     * db.find(from[User].filter(u => u.id == 1).map(u => u.name))
     * }}}
     */
    inline def find[T](inline query: Query[T])(using
        ec: JdbcExecutionContext,
        d: JdbcDecoder[T],
        l: Logger
    ): Option[T] =
        findCompiled[T](QueryCompiler.compile[T](query))

    /**
     * Returns the total row count of a query.
     *
     * {{{
     * db.fetchCount(from[User])
     * }}}
     */
    inline def fetchCount[T](inline query: Query[T])(using
        ec: JdbcExecutionContext,
        l: Logger
    ): Long =
        val sizeQuery = QueryCompiler.compileCount(query)
        fetchCompiled[Long](sizeQuery).head

    /**
     * Tests whether a query returns at least one row.
     *
     * {{{
     * db.fetchExists(from[User].filter(u => u.id == 1))
     * }}}
     */
    inline def fetchExists[T](inline query: Query[T])(using
        ec: JdbcExecutionContext,
        l: Logger
    ): Boolean =
        val existsQuery = QueryCompiler.compileExists(query)
        fetchCompiled[Boolean](existsQuery).head

    /**
     * Generates the SQL string for a query without executing it.
     * Useful for debugging.
     *
     * {{{
     * db.showSql(from[User])
     * }}}
     */
    inline def showSql[T](inline query: Query[T]): (String, Array[Any]) =
        showSqlCompiled(QueryCompiler.compile[T](query))

    private def showSqlCompiled(query: Query[?]): (String, Array[Any]) =
        val (sql, args) = renderQuery(query.query)
        sql -> args.map(arg => arg.value: Any)

    /**
     * Streams a query result in cursor batches, invoking the callback
     * for each batch. Useful for processing large result sets without
     * loading all rows into memory.
     *
     * {{{
     * db.cursorFetch(from[User], fetchSize = 100)(cursor =>
     *     cursor.data.foreach(println)
     * )
     * }}}
     */
    inline def cursorFetch[T, R](
        inline query: Query[T],
        fetchSize: Int
    )(using
        ec: JdbcExecutionContext,
        d: JdbcDecoder[T],
        l: Logger
    )(f: Cursor[T] => R): Unit =
        cursorFetchCompiled(QueryCompiler.compile[T](query), fetchSize)(f)

    private def cursorFetchCompiled[T, R](
        query: Query[?],
        fetchSize: Int
    )(using
        ec: JdbcExecutionContext,
        d: JdbcDecoder[T],
        l: Logger
    )(f: Cursor[T] => R): Unit =
        val (sql, args) = renderQuery(query.query)
        execute(c => jdbcCursorQuery(c, sql, args, fetchSize, f))

    private def pageDataAst(query: SqlQuery, offset: Int, fetch: Int): SqlQuery =
        val limit = Some(
            SqlLimit(
                Some(SqlExpr.NumberLiteral(offset)),
                Some(SqlFetch(SqlExpr.NumberLiteral(fetch), SqlFetchUnit.RowCount, SqlFetchMode.Only))
            )
        )
        query match
            case select: SqlQuery.Select =>
                select.copy(limit = limit)
            case set: SqlQuery.Set =>
                set.copy(limit = limit)
            case values: SqlQuery.Values =>
                values.copy(limit = limit)
            case withQuery: SqlQuery.With =>
                withQuery.copy(query = pageDataAst(withQuery.query, offset, fetch))

    private def ignoreFailure(body: => Unit): Unit =
        try
            body
        catch
            case _: Throwable =>
                ()

    /**
     * Runs a block in a JDBC transaction, restoring the connection's
     * previous auto-commit and isolation state before returning it.
     */
    private[sqala] def runTransaction[T](
        isolation: Option[Int]
    )(block: JdbcTransactionContext ?=> T): T =
        val conn = dataSource.getConnection()
        var previousAutoCommit = true
        var previousIsolation = Connection.TRANSACTION_NONE
        try
            previousAutoCommit = conn.getAutoCommit()
            previousIsolation = conn.getTransactionIsolation()
            conn.setAutoCommit(false)
            isolation.foreach(i => conn.setTransactionIsolation(i))
            given JdbcTransactionContext =
                JdbcTransactionContext(conn)
            val result = block
            conn.commit()
            result
        catch
            case e: Throwable =>
                ignoreFailure(conn.rollback())
                throw e
        finally
            ignoreFailure(conn.setTransactionIsolation(previousIsolation))
            ignoreFailure(conn.setAutoCommit(previousAutoCommit))
            ignoreFailure(conn.close())

    /**
     * Returns the transaction context of the current transaction.
     *
     * {{{
     * db.executeTransaction:
     *     val tx = db.currentTransaction
     *     val savepoint = tx.createSavepoint()
     *     ...
     * }}}
     */
    def currentTransaction(using tx: JdbcTransactionContext): JdbcTransactionContext =
        tx

    /**
     * Executes a block of operations within a database transaction.
     * If an existing transaction context is in scope, the block joins
     * that transaction. Otherwise the current `JdbcExecutionContext` decides
     * whether to create a native transaction or join a framework-managed
     * transaction. A native transaction is rolled back if an exception
     * is thrown, and committed otherwise.
     *
     * {{{
     * db.executeTransaction {
     *     db.insert(User(1, "Alice"))
     *     db.insert(User(2, "Bob"))
     * }
     * }}}
     */
    inline def executeTransaction[T](
        block: JdbcTransactionContext ?=> T
    )(using ec: JdbcExecutionContext): T =
        summonFrom:
            case tx: JdbcTransactionContext =>
                block(using tx)
            case _ =>
                ec.withTransaction(this, None)(block)

    /**
     * Executes a block of operations within a database transaction
     * at the specified isolation level. If an existing transaction
     * context is in scope, the block joins that transaction and the
     * requested isolation level is ignored. Otherwise the current
     * `JdbcExecutionContext` decides how the transaction is created.
     *
     * {{{
     * db.executeTransactionWithIsolation(TransactionIsolation.Serializable) {
     *     db.insert(User(1, "Alice"))
     *     db.insert(User(2, "Bob"))
     * }
     * }}}
     */
    inline def executeTransactionWithIsolation[T](
        isolation: TransactionIsolation
    )(block: JdbcTransactionContext ?=> T)(using ec: JdbcExecutionContext): T =
        summonFrom:
            case tx: JdbcTransactionContext =>
                block(using tx)
            case _ =>
                ec.withTransaction(this, Some(isolation.jdbcIsolation))(block)

/**
 * Transaction context providing the underlying JDBC connection
 * to `JdbcExecutionContext` during a transaction block.
 */
final class JdbcTransactionContext(
    private[sqala] val connection: Connection
):
    /**
     * Creates an unnamed savepoint for the current transaction.
     */
    def createSavepoint(): Savepoint =
        connection.setSavepoint()

    /**
     * Creates a named savepoint for the current transaction.
     */
    def createSavepoint(name: String): Savepoint =
        connection.setSavepoint(name)

    /**
     * Rolls the current transaction back to the given savepoint.
     */
    def rollbackToSavepoint(savepoint: Savepoint): Unit =
        connection.rollback(savepoint)

    /**
     * Releases the given savepoint.
     */
    def releaseSavepoint(savepoint: Savepoint): Unit =
        connection.releaseSavepoint(savepoint)

/**
 * JDBC transaction isolation levels, maps to
 * `java.sql.Connection` constants.
 */
enum TransactionIsolation(private[sqala] val jdbcIsolation: Int):
    case None extends TransactionIsolation(Connection.TRANSACTION_NONE)
    case ReadUncommitted extends TransactionIsolation(Connection.TRANSACTION_READ_UNCOMMITTED)
    case ReadCommitted extends TransactionIsolation(Connection.TRANSACTION_READ_COMMITTED)
    case RepeatableRead extends TransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ)
    case Serializable extends TransactionIsolation(Connection.TRANSACTION_SERIALIZABLE)

/**
 * Provides a connection for a JDBC operation. Implementations decide
 * whether the connection is borrowed from the pool and released after
 * the operation, or reused from the current transaction.
 */
trait JdbcExecutionContext:
    /**
     * Runs `f` with a connection. The context owns the connection
     * lifecycle and is responsible for releasing it when appropriate.
     */
    def withConnection[T](context: JdbcContext)(f: Connection => T): T

    /**
     * Runs `block` in a transaction. The default implementation
     * creates a JDBC transaction. Integration modules can override
     * this to join an existing framework-managed transaction.
     */
    def withTransaction[T](
        context: JdbcContext,
        isolation: Option[Int]
    )(block: JdbcTransactionContext ?=> T): T =
        context.runTransaction(isolation)(block)

object JdbcExecutionContext:
    given withTransaction(using c: JdbcTransactionContext): JdbcExecutionContext with
        def withConnection[T](context: JdbcContext)(f: Connection => T): T =
            f(c.connection)

    given withoutTransaction(using NotGiven[JdbcTransactionContext]): JdbcExecutionContext with
        def withConnection[T](context: JdbcContext)(f: Connection => T): T =
            val conn = context.dataSource.getConnection()
            try
                f(conn)
            finally
                try
                    conn.close()
                catch
                    case _: Throwable =>
                        ()