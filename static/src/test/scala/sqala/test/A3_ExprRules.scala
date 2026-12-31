package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.test.StaticFixture.{lines, messages, sql}

/**
 * Expression-level semantic rules: window frame ordering and unit types,
 * variable-free frame bounds, aggregate filters, grouping expressions,
 * and the clause-specific restrictions on scalar values.
 */
class A3_ExprRules extends munit.FunSuite:
    test("a rows frame accepts every non-reversed bound pair"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].map(u => (
                a = count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(unboundedPreceding, 1.preceding)),
                b = count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(unboundedPreceding, currentRow)),
                c = count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(unboundedPreceding, 1.following)),
                d = count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(unboundedPreceding, unboundedFollowing)),
                e = count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(1.preceding, currentRow)),
                f = count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(1.preceding, 1.following)),
                g = count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(1.preceding, unboundedFollowing)),
                h = count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(currentRow, 1.following)),
                i = count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(currentRow, unboundedFollowing)),
                j = count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(1.following, unboundedFollowing))
            )))),
            lines(
                "SELECT",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS "c1",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS "c2",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC ROWS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING) AS "c3",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS "c4",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS "c5",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS "c6",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC ROWS BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING) AS "c7",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) AS "c8",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS "c9",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING) AS "c10"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )

    test("a rows frame accepts equal bound kinds"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].map(u => (
                a = count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(2.preceding, 1.preceding)),
                b = count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(currentRow, currentRow)),
                c = count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(1.following, 2.following))
            )))),
            lines(
                "SELECT",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS "c1",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC ROWS BETWEEN CURRENT ROW AND CURRENT ROW) AS "c2",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS "c3"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )

    test("a rows frame rejects illegal unbounded endpoints"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(unboundedPreceding, unboundedPreceding))))")),
            List("A frame cannot end at `unboundedPreceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(unboundedFollowing, unboundedFollowing))))")),
            List("A frame cannot start from `unboundedFollowing`.")
        )

    test("a rows frame rejects every reversed bound pair"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(1.preceding, unboundedPreceding))))")),
            List("Frame starting from `preceding` cannot end at `unboundedPreceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(currentRow, unboundedPreceding))))")),
            List("Frame starting from `currentRow` cannot end at `unboundedPreceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(currentRow, 1.preceding))))")),
            List("Frame starting from `currentRow` cannot end at `preceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(1.following, unboundedPreceding))))")),
            List("Frame starting from `following` cannot end at `unboundedPreceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(1.following, 2.preceding))))")),
            List("Frame starting from `following` cannot end at `preceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(1.following, currentRow))))")),
            List("Frame starting from `following` cannot end at `currentRow`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(unboundedFollowing, unboundedPreceding))))")),
            List("Frame starting from `unboundedFollowing` cannot end at `unboundedPreceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(unboundedFollowing, 1.preceding))))")),
            List("Frame starting from `unboundedFollowing` cannot end at `preceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(unboundedFollowing, currentRow))))")),
            List("Frame starting from `unboundedFollowing` cannot end at `currentRow`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(unboundedFollowing, 1.following))))")),
            List("Frame starting from `unboundedFollowing` cannot end at `following`.")
        )

    test("a range frame accepts every non-reversed bound pair"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].map(u => (
                a = count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(unboundedPreceding, 1.preceding)),
                b = count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(unboundedPreceding, currentRow)),
                c = count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(unboundedPreceding, 1.following)),
                d = count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(unboundedPreceding, unboundedFollowing)),
                e = count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(1.preceding, currentRow)),
                f = count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(1.preceding, 1.following)),
                g = count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(1.preceding, unboundedFollowing)),
                h = count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(currentRow, 1.following)),
                i = count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(currentRow, unboundedFollowing)),
                j = count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(1.following, unboundedFollowing))
            )))),
            lines(
                "SELECT",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC RANGE BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS "c1",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS "c2",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC RANGE BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING) AS "c3",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS "c4",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS "c5",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC RANGE BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS "c6",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC RANGE BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING) AS "c7",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC RANGE BETWEEN CURRENT ROW AND 1 FOLLOWING) AS "c8",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS "c9",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC RANGE BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING) AS "c10"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )

    test("a range frame accepts equal bound kinds"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].map(u => (
                a = count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(2.preceding, 1.preceding)),
                b = count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(currentRow, currentRow)),
                c = count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(1.following, 2.following))
            )))),
            lines(
                "SELECT",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC RANGE BETWEEN 2 PRECEDING AND 1 PRECEDING) AS "c1",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC RANGE BETWEEN CURRENT ROW AND CURRENT ROW) AS "c2",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC RANGE BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS "c3"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )

    test("a range frame rejects illegal unbounded endpoints"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(unboundedPreceding, unboundedPreceding))))")),
            List("A frame cannot end at `unboundedPreceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(unboundedFollowing, unboundedFollowing))))")),
            List("A frame cannot start from `unboundedFollowing`.")
        )

    test("a range frame rejects every reversed bound pair"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(1.preceding, unboundedPreceding))))")),
            List("Frame starting from `preceding` cannot end at `unboundedPreceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(currentRow, unboundedPreceding))))")),
            List("Frame starting from `currentRow` cannot end at `unboundedPreceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(currentRow, 1.preceding))))")),
            List("Frame starting from `currentRow` cannot end at `preceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(1.following, unboundedPreceding))))")),
            List("Frame starting from `following` cannot end at `unboundedPreceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(1.following, 2.preceding))))")),
            List("Frame starting from `following` cannot end at `preceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(1.following, currentRow))))")),
            List("Frame starting from `following` cannot end at `currentRow`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(unboundedFollowing, unboundedPreceding))))")),
            List("Frame starting from `unboundedFollowing` cannot end at `unboundedPreceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(unboundedFollowing, 1.preceding))))")),
            List("Frame starting from `unboundedFollowing` cannot end at `preceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(unboundedFollowing, currentRow))))")),
            List("Frame starting from `unboundedFollowing` cannot end at `currentRow`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(unboundedFollowing, 1.following))))")),
            List("Frame starting from `unboundedFollowing` cannot end at `following`.")
        )

    test("a groups frame accepts every non-reversed bound pair"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].map(u => (
                a = count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(unboundedPreceding, 1.preceding)),
                b = count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(unboundedPreceding, currentRow)),
                c = count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(unboundedPreceding, 1.following)),
                d = count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(unboundedPreceding, unboundedFollowing)),
                e = count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(1.preceding, currentRow)),
                f = count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(1.preceding, 1.following)),
                g = count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(1.preceding, unboundedFollowing)),
                h = count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(currentRow, 1.following)),
                i = count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(currentRow, unboundedFollowing)),
                j = count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(1.following, unboundedFollowing))
            )))),
            lines(
                "SELECT",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC GROUPS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS "c1",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC GROUPS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS "c2",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC GROUPS BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING) AS "c3",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC GROUPS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS "c4",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW) AS "c5",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC GROUPS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS "c6",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC GROUPS BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING) AS "c7",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC GROUPS BETWEEN CURRENT ROW AND 1 FOLLOWING) AS "c8",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC GROUPS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS "c9",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC GROUPS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING) AS "c10"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )

    test("a groups frame accepts equal bound kinds"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].map(u => (
                a = count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(2.preceding, 1.preceding)),
                b = count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(currentRow, currentRow)),
                c = count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(1.following, 2.following))
            )))),
            lines(
                "SELECT",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC GROUPS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS "c1",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC GROUPS BETWEEN CURRENT ROW AND CURRENT ROW) AS "c2",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC GROUPS BETWEEN 1 FOLLOWING AND 2 FOLLOWING) AS "c3"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )

    test("a groups frame rejects illegal unbounded endpoints"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(unboundedPreceding, unboundedPreceding))))")),
            List("A frame cannot end at `unboundedPreceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(unboundedFollowing, unboundedFollowing))))")),
            List("A frame cannot start from `unboundedFollowing`.")
        )

    test("a groups frame rejects every reversed bound pair"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(1.preceding, unboundedPreceding))))")),
            List("Frame starting from `preceding` cannot end at `unboundedPreceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(currentRow, unboundedPreceding))))")),
            List("Frame starting from `currentRow` cannot end at `unboundedPreceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(currentRow, 1.preceding))))")),
            List("Frame starting from `currentRow` cannot end at `preceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(1.following, unboundedPreceding))))")),
            List("Frame starting from `following` cannot end at `unboundedPreceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(1.following, 2.preceding))))")),
            List("Frame starting from `following` cannot end at `preceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(1.following, currentRow))))")),
            List("Frame starting from `following` cannot end at `currentRow`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(unboundedFollowing, unboundedPreceding))))")),
            List("Frame starting from `unboundedFollowing` cannot end at `unboundedPreceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(unboundedFollowing, 1.preceding))))")),
            List("Frame starting from `unboundedFollowing` cannot end at `preceding`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(unboundedFollowing, currentRow))))")),
            List("Frame starting from `unboundedFollowing` cannot end at `currentRow`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(unboundedFollowing, 1.following))))")),
            List("Frame starting from `unboundedFollowing` cannot end at `following`.")
        )

    test("a single-bound frame ends at the current row"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].map(u => (
                a = count().over(partitionBy(u.id).sortBy(u.id).rows(unboundedPreceding)),
                b = count().over(partitionBy(u.id).sortBy(u.id).range(1.preceding)),
                c = count().over(partitionBy(u.id).sortBy(u.id).groups(1L.preceding)),
                d = count().over(partitionBy(u.id).sortBy(u.id).rows(currentRow)),
                e = count().over(partitionBy(u.id).sortBy(u.id).range(currentRow)),
                f = count().over(partitionBy(u.id).sortBy(u.id).groups(currentRow))
            )))),
            lines(
                "SELECT",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC ROWS UNBOUNDED PRECEDING) AS "c1",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC RANGE 1 PRECEDING) AS "c2",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC GROUPS 1 PRECEDING) AS "c3",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC ROWS CURRENT ROW) AS "c4",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC RANGE CURRENT ROW) AS "c5",""",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."id" ASC GROUPS CURRENT ROW) AS "c6"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rows(1.following))))")),
            List("Frame starting from `following` cannot end at `currentRow`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).range(1.following))))")),
            List("Frame starting from `following` cannot end at `currentRow`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).groups(1.following))))")),
            List("Frame starting from `following` cannot end at `currentRow`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rows(unboundedFollowing))))")),
            List("Frame starting from `unboundedFollowing` cannot end at `currentRow`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).range(unboundedFollowing))))")),
            List("Frame starting from `unboundedFollowing` cannot end at `currentRow`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).groups(unboundedFollowing))))")),
            List("Frame starting from `unboundedFollowing` cannot end at `currentRow`.")
        )

    test("a rows or groups frame bound must be an integer"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(1.0.preceding, currentRow))))")),
            List("Frame bound type is incompatible with the `sortBy` expression.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(currentRow, \"x\".following))))")),
            List("Frame bound type is incompatible with the `sortBy` expression.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).groupsBetween(1.day.preceding, currentRow))))")),
            List("Frame bound type is incompatible with the `sortBy` expression.")
        )

    test("a range frame bound must match the ordering expression type"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => count().over(partitionBy(w.id).sortBy(w.birth).rangeBetween(1.day.preceding, currentRow))))),
            lines(
                "SELECT",
                """    COUNT(*) OVER (PARTITION BY "t1"."id" ORDER BY "t1"."birth" ASC RANGE BETWEEN INTERVAL '1' DAY PRECEDING AND CURRENT ROW) AS "c1"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => count().over(partitionBy(w.id).sortBy(w.birth).rangeBetween(1.preceding, currentRow))))")),
            List("Frame bound type is incompatible with the `sortBy` expression.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rangeBetween(1.day.preceding, currentRow))))")),
            List("Frame bound type is incompatible with the `sortBy` expression.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.name).rangeBetween(1.preceding, currentRow))))")),
            List("Frame bound type is incompatible with the `sortBy` expression.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.name).rowsBetween(1.preceding, currentRow))))")),
            List()
        )

    test("a frame bound must not contain variables"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(u.id.preceding, currentRow))))")),
            List("Argument must not contain variables.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(currentRow, count().following))))")),
            List("Argument must not contain variables.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(currentRow, count().over().following))))")),
            List("Argument must not contain variables.")
        )

    test("filter is only available on aggregate functions"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].map(u => (a = count().filter(u.age > 18), b = sum(u.age).filter(u.age > 18).filter(u.id > 0))))),
            lines(
                "SELECT",
                """    COUNT(*) FILTER (WHERE "t1"."age" > 18) AS "c1",""",
                """    SUM("t1"."age") FILTER (WHERE "t1"."age" > 18 AND "t1"."id" > 0) AS "c2"""",
                "FROM",
                """    "user" AS "t1""""
            )
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => u.id.filter(u.age > 18)))")),
            List("`filter` specified, but this expression is not an aggregate function.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].map(u => count().over().filter(u.age > 18)))")),
            List("`filter` specified, but this expression is not an aggregate function.")
        )
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => count().filter(u.age)))").contains("Type Int cannot be converted to SQL boolean"))

    test("grouping requires a grouping expression of the same level"):
        assertEquals(compileErrors("QueryCompiler.compile(from[User].groupBy(u => (id = u.id)).map(u => grouping((u.id))))"), "")
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].groupBy(u => (id = u.id)).map(u => grouping(u.name)))")),
            List("Arguments to `grouping` must be grouping expressions of the associated query level.")
        )
        assertEquals(compileErrors("QueryCompiler.compile(from[User].groupBySets(u => cube((u.id), (u.age))).map(u => count()))"), "")
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].groupBySets(u => rollup((u.id), 1)).map(u => count()))")),
            List("Scalar values are not allowed in `groupBySets`.")
        )

    test("scalar values are not allowed in sortBy or groupBy"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].sortBy(u => 1))")),
            List("Scalar values are not allowed in `sortBy`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].groupBy(u => 1).map(u => count()))")),
            List("Scalar values are not allowed in `groupBy`.")
        )
        assertEquals(compileErrors("QueryCompiler.compile(from[User].sortBy(u => u.id))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.id).map(u => ((u.id), count())))"), "")

    test("sortBy after mapDistinct must reference a projected expression"):
        assertEquals(compileErrors("QueryCompiler.compile(from[User].mapDistinct(u => (id = u.id)).sortBy(s => s.id))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].mapDistinct(u => (id = u.id)).sortBy(s => s.id.desc))"), "")
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].mapDistinct(u => (id = u.id)).sortBy(s => s.id + 1))")),
            List("For `mapDistinct`, `sortBy` expressions must appear in `map`.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].mapDistinct(u => (id = u.id)).sortBy(s => 1))")),
            List("For `mapDistinct`, `sortBy` expressions must appear in `map`.")
        )
        assertEquals(
            compileErrors("QueryCompiler.compile(from[User].mapDistinct(u => u.id).sortBy(s => s))"),
            ""
        )

    test("take zero or one yields a single-row subquery"):
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => p.id).take(0).asExpr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => p.id).take(1).asExpr))"), "")
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => p.id).take(2).asExpr))").contains("More than one row returned by a subquery used as an expression"))