package sqala.test

import sqala.dialect.PostgresqlDialect
import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.test.StaticFixture.lines

/**
 * `UPDATE` assignments and conditions through the builder.
 */
class D2_Update extends munit.FunSuite:
    test("each set call adds one assignment"):
        assertEquals(
            QueryCompiler.compile(update[User].set(u => u.name := "x").set(u => u.age := 1).where(u => u.id === 1)).sql(PostgresqlDialect),
            """UPDATE "user" AS "t1" SET "name" = 'x', "age" = 1 WHERE "t1"."id" = 1"""
        )

    test("the assigned expression may reference the updated table"):
        assertEquals(
            QueryCompiler.compile(update[User].set(u => u.age := u.age + 1).where(u => u.id === 1)).sql(PostgresqlDialect),
            """UPDATE "user" AS "t1" SET "age" = "t1"."age" + 1 WHERE "t1"."id" = 1"""
        )

    test("the assigned expression may be a scalar subquery"):
        assertEquals(
            QueryCompiler.compile(update[Wide].set(w => w.score := from[Wide].map(x => x.score).take(1).asExpr)).sql(PostgresqlDialect),
            lines(
                """UPDATE "wide" AS "t1" SET "score" = (""",
                "    SELECT",
                """        "t2"."score" AS "c1"""",
                "    FROM",
                """        "wide" AS "t2"""",
                "    LIMIT 1",
                ")"
            )
        )

    test("an optional column may be set to null"):
        assertEquals(
            QueryCompiler.compile(update[Wide].set(w => w.score := (None: Option[Long])).where(w => w.id === 1)).sql(PostgresqlDialect),
            """UPDATE "wide" AS "t1" SET "score" = CAST(NULL AS BIGINT) WHERE "t1"."id" = 1"""
        )

    test("an optional column may be set to a present value"):
        assertEquals(
            QueryCompiler.compile(update[Wide].set(w => w.score := (Some(2L): Option[Long])).where(w => w.id === 1)).sql(PostgresqlDialect),
            """UPDATE "wide" AS "t1" SET "score" = 2 WHERE "t1"."id" = 1"""
        )

    test("without a condition the update covers every row"):
        assertEquals(
            QueryCompiler.compile(update[User].set(u => u.age := 0)).sql(PostgresqlDialect),
            """UPDATE "user" AS "t1" SET "age" = 0"""
        )

    test("repeated conditions accumulate with AND"):
        assertEquals(
            QueryCompiler.compile(update[User].set(u => u.age := 0).where(u => u.id === 1).where(u => u.age > 0)).sql(PostgresqlDialect),
            """UPDATE "user" AS "t1" SET "age" = 0 WHERE "t1"."id" = 1 AND "t1"."age" > 0"""
        )

    test("the assigned type must match the column type"):
        assert(compileErrors("""QueryCompiler.compile(update[User].set(u => u.name := 1))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(update[User].set(u => u.age := "x"))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(update[Wide].set(w => w.score := "x"))""").nonEmpty)
        assertEquals(
            compileErrors("""QueryCompiler.compile(update[Wide].set(w => w.score := (Some(1L): Option[Long])))"""),
            ""
        )

    test("an assignment requires the exact column type"):
        assert(compileErrors("""QueryCompiler.compile(update[Wide].set(w => w.score := 1))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(update[User].set(u => u.id := 1L))""").nonEmpty)

    test("only a column may be assigned to"):
        assert(compileErrors("""QueryCompiler.compile(update[User].set(u => (u.age + 1) := 2))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(update[User].set(u => 1 := 2))""").nonEmpty)

    test("the condition must be a boolean expression allowed in where"):
        assert(compileErrors("""QueryCompiler.compile(update[User].set(u => u.age := 1).where(u => u.age))""").nonEmpty)
        assert(
            compileErrors("""QueryCompiler.compile(update[User].set(u => u.age := 1).where(u => count(u.id) > 1))""")
                .contains("Aggregate functions are not allowed in `where`")
        )

    test("an assignment rejects aggregates and window functions"):
        assert(
            compileErrors("""QueryCompiler.compile(update[Nums].set(n => n.l := count()))""")
                .contains("Aggregate functions are not allowed in `set`")
        )
        assert(
            compileErrors("""QueryCompiler.compile(update[Nums].set(n => n.l := rowNumber().over()))""")
                .contains("Window functions are not allowed in `set`")
        )
        assert(
            compileErrors("""QueryCompiler.compile(update[Nums].set(n => n.l := count().over()))""")
                .contains("Window functions are not allowed in `set`")
        )

    test("an update without assignments is rejected"):
        interceptMessage[IllegalArgumentException](
            "requirement failed: `update` requires at least one `set` assignment."
        ):
            QueryCompiler.compile(update[User].where(u => u.id === 1)).sql(PostgresqlDialect)
        interceptMessage[IllegalArgumentException](
            "requirement failed: `update` requires at least one `set` assignment."
        ):
            QueryCompiler.compile(update[User]).sql(PostgresqlDialect)