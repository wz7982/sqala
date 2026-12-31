package userland

import sqala.jdbc.*
import sqala.jdbc.dialect.PostgresqlJdbcDialect
import sqala.static.dsl.*

case class ExternalJdbcUser(@sqala.metadata.primaryKey id: Int, name: String)

class J12_ExternalJdbcInline extends munit.FunSuite:
    private def compileOnly(db: JdbcContext)(using
        ec: JdbcExecutionContext,
        l: Logger
    ): Unit =
        val _: List[(id: Int, name: String)] =
            db.fetch(from[ExternalJdbcUser].filter(u => u.id >= 1).map(u => (id = u.id, name = u.name)))
        val _: List[String] = db.fetchTo[String](from[ExternalJdbcUser].map(u => u.name))
        val _: Long = db.fetchCount(from[ExternalJdbcUser])
        val _: Boolean = db.fetchExists(from[ExternalJdbcUser])
        val _: Page[(id: Int, name: String)] =
            db.page(from[ExternalJdbcUser].map(u => (id = u.id, name = u.name)), 1, 10)
        val _: Int = db.execute(update[ExternalJdbcUser].set(u => u.name := "x").where(u => u.id == 1))
        val _: Int = db.execute(delete[ExternalJdbcUser].where(u => u.id == 1))
        val _: Int = db.execute(insert[ExternalJdbcUser].values(Seq(ExternalJdbcUser(1, "x"))))
        ()

    test("JDBC inline query macros expand outside the sqala package"):
        val db = JdbcContext(new org.postgresql.ds.PGSimpleDataSource(), PostgresqlJdbcDialect, false)
        val (sql, args) = db.showSql(
            from[ExternalJdbcUser]
                .filter(u => u.id == 1)
                .map(u => (id = u.id, name = u.name))
        )
        assert(sql.contains("SELECT"), sql)
        assert(sql.contains("\"name\""), sql)
        assertEquals(args.toList, List(1))

        if false then
            compileOnly(db)(using JdbcExecutionContext.withoutTransaction, Logger.noop)