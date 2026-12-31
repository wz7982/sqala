package sqala.test

import sqala.dialect.PostgresqlDialect
import sqala.metadata.{column, table}
import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.statement.dml.*

import scala.compiletime.testing.typeCheckErrors

@table("custom_users")
case class DmlCustomUser(@column("USER_ID") id: Int, @column("USER_NAME") name: String)

class D4_Dml extends munit.FunSuite:
    case class User(id: Int, name: String, age: Int)
    case class Wide(id: Int, name: String, score: Option[Long])
    case class Post(id: Int, userId: Int, title: String, viewCount: Int)

    test("insert values from a single row and a sequence"):
        assertEquals(
            QueryCompiler.compile(insert[User](u => (u.id, u.name)).values(Seq((1, "Alice")))).sql(PostgresqlDialect),
            """INSERT INTO "user" ("id", "name") VALUES (1, 'Alice')"""
        )
        assertEquals(
            QueryCompiler.compile(insert[User](u => (u.id, u.name)).values(List((1, "Alice"), (2, "Bob")))).sql(PostgresqlDialect),
            """INSERT INTO "user" ("id", "name") VALUES (1, 'Alice'), (2, 'Bob')"""
        )
        assertEquals(
            QueryCompiler.compile(insert[User](u => u.name).values(Seq("Alice"))).sql(PostgresqlDialect),
            """INSERT INTO "user" ("name") VALUES ('Alice')"""
        )
        assertEquals(
            QueryCompiler.compile(insert[User](u => (u.age, u.id)).values(Seq((20, 1)))).sql(PostgresqlDialect),
            """INSERT INTO "user" ("age", "id") VALUES (20, 1)"""
        )
        assertEquals(
            QueryCompiler.compile(insert[Wide](w => (w.id, w.score)).values(List((1, Some(2L)), (2, None)))).sql(PostgresqlDialect),
            """INSERT INTO "wide" ("id", "score") VALUES (1, 2), (2, CAST(NULL AS BIGINT))"""
        )

    test("insert entity rows with all columns inferred"):
        assertEquals(
            QueryCompiler.compile(
                insert[DmlCustomUser].values(Seq(DmlCustomUser(1, "a"), DmlCustomUser(2, "b")))
            ).sql(PostgresqlDialect),
            """INSERT INTO "custom_users" ("USER_ID", "USER_NAME") VALUES (1, 'a'), (2, 'b')"""
        )
        assertEquals(
            QueryCompiler.compile(
                insert[Wide].values(Seq(Wide(1, "a", Some(2L)), Wide(2, "b", None)))
            ).sql(PostgresqlDialect),
            """INSERT INTO "wide" ("id", "name", "score") VALUES (1, 'a', 2), (2, 'b', CAST(NULL AS BIGINT))"""
        )

    test("insert entity query infers all columns"):
        assertEquals(
            QueryCompiler.compile(
                insert[DmlCustomUser].query(from[User].map(u => DmlCustomUser(u.id, u.name)))
            ).sql(PostgresqlDialect),
            List(
                """INSERT INTO "custom_users" ("USER_ID", "USER_NAME") SELECT""",
                """    "t1"."id" AS "c1",""",
                """    "t1"."name" AS "c2"""",
                "FROM",
                """    "user" AS "t1""""
            ).mkString("\n")
        )

    test("insert from a query"):
        assertEquals(
            QueryCompiler.compile(
                insert[Post](p => (p.userId, p.title, p.viewCount))
                    .query(from[User].map(u => (u.id, u.name, u.age)))
            ).sql(PostgresqlDialect),
            List(
                """INSERT INTO "post" ("user_id", "title", "view_count") SELECT""",
                """    "t1"."id" AS "c1",""",
                """    "t1"."name" AS "c2",""",
                """    "t1"."age" AS "c3"""",
                "FROM",
                """    "user" AS "t1""""
            ).mkString("\n")
        )

    test("update assignments and conditions"):
        assertEquals(
            QueryCompiler.compile(
                update[User].set(u => u.name := "x").set(u => u.age := 1).where(u => u.id === 1)
            ).sql(PostgresqlDialect),
            """UPDATE "user" AS "t1" SET "name" = 'x', "age" = 1 WHERE "t1"."id" = 1"""
        )
        assertEquals(
            QueryCompiler.compile(
                update[User].set(u => u.age := u.age + 1).where(u => u.id === 1)
            ).sql(PostgresqlDialect),
            """UPDATE "user" AS "t1" SET "age" = "t1"."age" + 1 WHERE "t1"."id" = 1"""
        )
        assertEquals(
            QueryCompiler.compile(
                update[Wide].set(w => w.score := (None: Option[Long])).where(w => w.id === 1)
            ).sql(PostgresqlDialect),
            """UPDATE "wide" AS "t1" SET "score" = CAST(NULL AS BIGINT) WHERE "t1"."id" = 1"""
        )
        assertEquals(
            QueryCompiler.compile(
                update[Wide].set(w => w.score := (Some(2L): Option[Long])).where(w => w.id === 1)
            ).sql(PostgresqlDialect),
            """UPDATE "wide" AS "t1" SET "score" = 2 WHERE "t1"."id" = 1"""
        )
        assertEquals(
            QueryCompiler.compile(update[User].set(u => u.age := 0)).sql(PostgresqlDialect),
            """UPDATE "user" AS "t1" SET "age" = 0"""
        )
        assertEquals(
            QueryCompiler.compile(
                update[User].set(u => u.age := 0).where(u => u.id === 1).where(u => u.age > 0)
            ).sql(PostgresqlDialect),
            """UPDATE "user" AS "t1" SET "age" = 0 WHERE "t1"."id" = 1 AND "t1"."age" > 0"""
        )

    test("update assignment accepts a scalar subquery"):
        assertEquals(
            QueryCompiler.compile(
                update[Wide].set(w => w.score := from[Wide].map(x => x.score).take(1).asExpr)
            ).sql(PostgresqlDialect),
            List(
                """UPDATE "wide" AS "t1" SET "score" = (""",
                "    SELECT",
                """        "t2"."score" AS "c1"""",
                "    FROM",
                """        "wide" AS "t2"""",
                "    LIMIT 1",
                ")"
            ).mkString("\n")
        )

    test("delete conditions"):
        assertEquals(
            QueryCompiler.compile(delete[User].where(u => u.id === 1)).sql(PostgresqlDialect),
            """DELETE FROM "user" AS "t1" WHERE "t1"."id" = 1"""
        )
        assertEquals(
            QueryCompiler.compile(delete[User].where(u => u.id === 1).where(u => u.age > 0)).sql(PostgresqlDialect),
            """DELETE FROM "user" AS "t1" WHERE "t1"."id" = 1 AND "t1"."age" > 0"""
        )
        assertEquals(
            QueryCompiler.compile(delete[User]).sql(PostgresqlDialect),
            """DELETE FROM "user" AS "t1""""
        )
        assertEquals(
            QueryCompiler.compile(delete[Wide].where(w => w.score.isEmpty)).sql(PostgresqlDialect),
            """DELETE FROM "wide" AS "t1" WHERE "t1"."score" IS NULL"""
        )
        assertEquals(
            QueryCompiler.compile(delete[Wide].where(w => !w.score.isEmpty)).sql(PostgresqlDialect),
            """DELETE FROM "wide" AS "t1" WHERE NOT("t1"."score" IS NULL)"""
        )

    test("delete where supports isDefined on an optional column"):
        assertEquals(
            QueryCompiler.compile(delete[Wide].where(w => w.score.isDefined)).sql(PostgresqlDialect),
            """DELETE FROM "wide" AS "t1" WHERE "t1"."score" IS NOT NULL"""
        )

    test("delete with correlated exists uses the next table alias"):
        assertEquals(
            QueryCompiler.compile(
                delete[User]
                    .where(u => u.age > 18 && exists(from[Post].filter(p => p.userId === u.id).map(p => p.id)))
            ).sql(PostgresqlDialect),
            List(
                """DELETE FROM "user" AS "t1" WHERE "t1"."age" > 18 AND EXISTS(""",
                "    SELECT",
                """        "t2"."id" AS "c1"""",
                "    FROM",
                """        "post" AS "t2"""",
                "    WHERE",
                """        "t2"."user_id" = "t1"."id"""",
                ")"
            ).mkString("\n")
        )

    test("DML uses entity table and column mappings and tuple assignments"):
        assertEquals(
            QueryCompiler.compile(
                insert[DmlCustomUser](u => (u.id, u.name)).values(Seq((1, "a")))
            ).sql(PostgresqlDialect),
            """INSERT INTO "custom_users" ("USER_ID", "USER_NAME") VALUES (1, 'a')"""
        )
        assertEquals(
            QueryCompiler.compile(
                update[DmlCustomUser]
                    .set(u => (u.id := 2, u.name := "b"))
                    .where(u => u.id === 1)
            ).sql(PostgresqlDialect),
            """UPDATE "custom_users" AS "t1" SET "USER_ID" = 2, "USER_NAME" = 'b' WHERE "t1"."USER_ID" = 1"""
        )

    test("statements can be compiled through QueryCompiler.compile"):
        val insertQuery = QueryCompiler.compile(
            insert[User](u => (u.id, u.name)).values(Seq((1, "Alice")))
        )
        assertEquals(
            insertQuery.sql(PostgresqlDialect),
            """INSERT INTO "user" ("id", "name") VALUES (1, 'Alice')"""
        )
        val updateQuery = QueryCompiler.compile(
            update[User].set(u => u.name := "x").where(u => u.id === 1)
        )
        assertEquals(
            updateQuery.sql(PostgresqlDialect),
            """UPDATE "user" AS "t1" SET "name" = 'x' WHERE "t1"."id" = 1"""
        )
        val deleteQuery = QueryCompiler.compile(
            delete[User].where(u => u.id === 1)
        )
        assertEquals(
            deleteQuery.sql(PostgresqlDialect),
            """DELETE FROM "user" AS "t1" WHERE "t1"."id" = 1"""
        )

    test("update requires the exact assigned column type"):
        val nameErrors = typeCheckErrors("""import sqala.static.dsl.*
import sqala.static.dsl.statement.dml.*
case class UpdateUser(id: Int, name: String)
def bad = update[UpdateUser].set(u => u.name := 1)
""")
        assert(nameErrors.nonEmpty, nameErrors)
        val numericErrors = typeCheckErrors("""import sqala.static.dsl.*
import sqala.static.dsl.statement.dml.*
case class UpdateNumeric(id: Int)
def bad = update[UpdateNumeric].set(u => u.id := 1L)
""")
        assert(numericErrors.nonEmpty, numericErrors)
        val optionErrors = typeCheckErrors("""import sqala.static.dsl.*
import sqala.static.dsl.statement.dml.*
case class UpdateOption(score: Option[Long])
def bad = update[UpdateOption].set(w => w.score := 1)
""")
        assert(optionErrors.nonEmpty, optionErrors)

    test("missing update assignments and empty insert rows are rejected"):
        interceptMessage[IllegalArgumentException](
            "requirement failed: `update` requires at least one `set` assignment."
        ):
            QueryCompiler.compile(update[User].where(u => u.id === 1)).sql(PostgresqlDialect)
        interceptMessage[IllegalArgumentException](
            "requirement failed: `insert` requires at least one row."
        ):
            QueryCompiler.compile(insert[User](u => (u.id, u.name)).values(Seq.empty[(Int, String)])).sql(PostgresqlDialect)