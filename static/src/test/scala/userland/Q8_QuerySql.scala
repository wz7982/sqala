package userland

import sqala.dialect.PostgresqlDialect
import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*

case class SqlUser(id: Int, name: String)
case class SqlEvent(id: Int, accountId: Int, amount: Long, kind: String, ts: Long)

object SqlQueries:
    inline def names =
        from[SqlUser].filter(u => u.id == 1).map(u => u.name)

    inline def projectedIds(q: TableQuery[SqlUser]) =
        q.map(_.id)

    inline def users =
        from[SqlUser]

class Q8_QuerySql extends munit.FunSuite:
    test("Query.sql compiles DSL queries from user code"):
        assertEquals(
            from[SqlUser].filter(u => u.id == 1).map(u => u.name).sql(PostgresqlDialect),
            List(
                "SELECT",
                """    "t1"."name" AS "c1"""",
                "FROM",
                """    "sql_user" AS "t1"""",
                "WHERE",
                """    "t1"."id" = 1"""
            ).mkString("\n")
        )

    test("Query.sql compiles table sources from user code"):
        assertEquals(
            from(tableRef[SqlUser]).filter(u => u.id == 1).map(u => u.name).sql(PostgresqlDialect),
            List(
                "SELECT",
                """    "t1"."name" AS "c1"""",
                "FROM",
                """    "sql_user" AS "t1"""",
                "WHERE",
                """    "t1"."id" = 1"""
            ).mkString("\n")
        )

    test("MATCH_RECOGNIZE compiles from user code"):
        val sql = from(
            tableRef[SqlEvent].matchRecognize(s =>
                s.partitionBy(e => e.accountId)
                    .sortBy(e => e.ts)
                    .define(d => (
                        start = true,
                        down = d.down.amount < prev(d.down.amount)
                    ))
                    .pattern(p => p.start ~ p.down.+)
                    .measures(d => (
                        id = finalized(last(d.down.id)),
                        kind = classifier(),
                        matchNo = matchNumber()
                    ))
            )
        ).map(r => r.id).sql(PostgresqlDialect)
        assert(sql.contains("MATCH_RECOGNIZE("), sql)
        assert(sql.contains("""FINAL LAST("down"."id") AS "c1""""), sql)
        assert(sql.contains("""CLASSIFIER() AS "c2""""), sql)
        assert(sql.contains("""MATCH_NUMBER() AS "c3""""), sql)

    test("Query.sql compiles reusable inline queries from user code"):
        assertEquals(
            SqlQueries.names.sql(PostgresqlDialect),
            List(
                "SELECT",
                """    "t1"."name" AS "c1"""",
                "FROM",
                """    "sql_user" AS "t1"""",
                "WHERE",
                """    "t1"."id" = 1"""
            ).mkString("\n")
        )

    test("Query.sql compiles inline defs taking an entity source"):
        assertEquals(
            SqlQueries.projectedIds(from[SqlUser]).sql(PostgresqlDialect),
            List(
                "SELECT",
                """    "t1"."id" AS "c1"""",
                "FROM",
                """    "sql_user" AS "t1""""
            ).mkString("\n")
        )

    test("Query.sql compiles inline defs taking an inline query value"):
        assertEquals(
            SqlQueries.projectedIds(SqlQueries.users).sql(PostgresqlDialect),
            List(
                "SELECT",
                """    "t1"."id" AS "c1"""",
                "FROM",
                """    "sql_user" AS "t1""""
            ).mkString("\n")
        )

    test("DML sql renders compiled insert, update and delete statements"):
        assertEquals(
            insert[SqlUser](u => (u.id, u.name)).values(Seq((1, "Alice"))).sql(PostgresqlDialect),
            """INSERT INTO "sql_user" ("id", "name") VALUES (1, 'Alice')"""
        )
        assertEquals(
            update[SqlUser].set(u => u.name := "Bob").where(u => u.id == 1).sql(PostgresqlDialect),
            """UPDATE "sql_user" AS "t1" SET "name" = 'Bob' WHERE "t1"."id" = 1"""
        )
        assertEquals(
            delete[SqlUser].where(u => u.id == 1).sql(PostgresqlDialect),
            """DELETE FROM "sql_user" AS "t1" WHERE "t1"."id" = 1"""
        )