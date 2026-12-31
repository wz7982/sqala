package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.test.StaticFixture.{lines, messages, sql}

@scalarFunction("LEFT")
def escapeLeft(x: String, n: Int): Option[String] =
    throw new CompileTimeOnlyError("escapeLeft")

@scalarFunction("f")
def escapeF(x: Int): Int =
    throw new CompileTimeOnlyError("escapeF")

/**
 * Escape hatches for non-standard sql: `rawExpr`, annotated scalar
 * functions, `asInlinedExpr` and `groupingSets`.
 *
 * The escape hatches produce column-like expressions, so they must stay
 * usable in `groupBy` and `sortBy`. Plain scalar values are rejected in
 * those clauses; the tests below pin both halves of that rule.
 */
class E1_EscapeHatch extends munit.FunSuite:
    test("rawExpr interpolates columns and values"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].filter(w => rawExpr"MATCH(${w.name}) AGAINST(${"x"})".as[Boolean]))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."name" AS "c2",""",
                """    "t1"."flag" AS "c3",""",
                """    "t1"."birth" AS "c4",""",
                """    "t1"."score" AS "c5"""",
                "FROM",
                """    "wide" AS "t1"""",
                "WHERE",
                """    (MATCH("t1"."name") AGAINST('x'))"""
            )
        )

    test("rawExpr escapes string values"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].filter(_ => rawExpr"${"a'b"}".as[Boolean]))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."name" AS "c2",""",
                """    "t1"."flag" AS "c3",""",
                """    "t1"."birth" AS "c4",""",
                """    "t1"."score" AS "c5"""",
                "FROM",
                """    "wide" AS "t1"""",
                "WHERE",
                """    ('a''b')"""
            )
        )

    test("rawExpr accepts a subquery argument"):
        assertEquals(
            compileErrors("""QueryCompiler.compile(from[Wide].filter(w => rawExpr"${w.id} = ${from[Wide].map(x => max(x.id)).asExpr}".as[Boolean]))"""),
            ""
        )

    test("a multi-row subquery argument reports an error instead of crashing the macro"):
        val out = compileErrors("""QueryCompiler.compile(from[Wide].filter(w => rawExpr"${w.id} IN ${from[Wide].map(x => x.id).asExpr}".as[Boolean]))""")
        assert(out.nonEmpty)
        assert(!out.contains("NoSuchElementException"))

    test("rawExpr requires an explicit result type"):
        assert(compileErrors("""QueryCompiler.compile(from[Wide].filter(w => rawExpr"1 = 1"))""").nonEmpty)

    test("annotated scalar function prints a custom function call"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => escapeLeft(w.name, 2)))),
            lines(
                "SELECT",
                """    LEFT("t1"."name", 2) AS "c1"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )

    test("annotated scalar function is allowed in groupBy"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].groupBy(w => escapeF(w.id)).map(w => count()))),
            lines(
                "SELECT",
                """    COUNT(*) AS "c1"""",
                "FROM",
                """    "wide" AS "t1"""",
                "GROUP BY",
                """    f("t1"."id")"""
            )
        )

    test("rawExpr is allowed in groupBy"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].groupBy(w => rawExpr"f(${w.id})".as[Int]).map(w => count()))),
            lines(
                "SELECT",
                """    COUNT(*) AS "c1"""",
                "FROM",
                """    "wide" AS "t1"""",
                "GROUP BY",
                """    (f("t1"."id"))"""
            )
        )

    test("annotated scalar function is allowed in sortBy"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].sortBy(w => escapeF(w.id)))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."name" AS "c2",""",
                """    "t1"."flag" AS "c3",""",
                """    "t1"."birth" AS "c4",""",
                """    "t1"."score" AS "c5"""",
                "FROM",
                """    "wide" AS "t1"""",
                "ORDER BY",
                """    f("t1"."id") ASC"""
            )
        )

    test("rawExpr is allowed in sortBy"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].sortBy(w => rawExpr"f(${w.id})".as[Int]))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."name" AS "c2",""",
                """    "t1"."flag" AS "c3",""",
                """    "t1"."birth" AS "c4",""",
                """    "t1"."score" AS "c5"""",
                "FROM",
                """    "wide" AS "t1"""",
                "ORDER BY",
                """    (f("t1"."id")) ASC"""
            )
        )

    test("escape hatches combine with ordering directions in sortBy"):
        assertEquals(compileErrors("""QueryCompiler.compile(from[Wide].sortBy(w => escapeF(w.id).desc))"""), "")
        assertEquals(compileErrors("""QueryCompiler.compile(from[Wide].sortBy(w => rawExpr"f(${w.id})".as[Int].ascNullsLast))"""), "")

    test("escape hatches are allowed in having and in a window partition"):
        assertEquals(
            compileErrors("""QueryCompiler.compile(from[Wide].groupBy(w => w.id).having(w => escapeF(w.id) > 1).map(w => count()))"""),
            ""
        )
        assertEquals(
            compileErrors("""QueryCompiler.compile(from[Wide].map(w => count().over(partitionBy(escapeF(w.id)))))"""),
            ""
        )

    test("plain scalar values are still rejected in groupBy and sortBy"):
        assert(
            compileErrors("QueryCompiler.compile(from[Wide].groupBy(w => 1).map(w => count()))")
                .contains("Scalar values are not allowed in `groupBy`")
        )
        assert(
            compileErrors("QueryCompiler.compile(from[Wide].sortBy(w => 1))")
                .contains("Scalar values are not allowed in `sortBy`")
        )
        assert(
            compileErrors("QueryCompiler.compile(from[Wide].groupBy(w => sum(w.id)).map(w => count()))")
                .contains("Aggregate functions are not allowed in `groupBy`")
        )

    test("asInlinedExpr renders a literal inline"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].filter(u => u.id === 1.asInlinedExpr))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t1"."name" AS "c2",""",
                """    "t1"."age" AS "c3"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    "t1"."id" = 1"""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[User].filter(u => u.id === 1.asInlinedExpr))),
            sql(QueryCompiler.compile(from[User].filter(u => u.id === 1)))
        )

    test("groupingSets prints empty, single and tuple grouping sets"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].groupBySets(u => groupingSets((), (u.id, u.age), u.id)).map(u => count()))),
            lines(
                "SELECT",
                """    COUNT(*) AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "GROUP BY",
                """    GROUPING SETS((), ("t1"."id", "t1"."age"), "t1"."id")"""
            )
        )

    test("a tuple grouping set keeps its parentheses in every position"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].groupBySets(u => groupingSets((), u.id, (u.id, u.age))).map(u => count()))),
            lines(
                "SELECT",
                """    COUNT(*) AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "GROUP BY",
                """    GROUPING SETS((), "t1"."id", ("t1"."id", "t1"."age"))"""
            )
        )

    test("groupingSets nests cube and rollup"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].groupBySets(u => groupingSets(cube(u.id, u.age), ())).map(u => count()))),
            lines(
                "SELECT",
                """    COUNT(*) AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "GROUP BY",
                """    GROUPING SETS(CUBE("t1"."id", "t1"."age"), ())"""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[User].groupBySets(u => groupingSets(rollup(u.id, u.age))).map(u => count()))),
            lines(
                "SELECT",
                """    COUNT(*) AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "GROUP BY",
                """    GROUPING SETS(ROLLUP("t1"."id", "t1"."age"))"""
            )
        )

    test("groupingSets prints a single grouping key"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].groupBySets(u => groupingSets(u.id)).map(u => count()))),
            lines(
                "SELECT",
                """    COUNT(*) AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "GROUP BY",
                """    GROUPING SETS("t1"."id")"""
            )
        )

    test("groupBySets keeps projected grouping keys valid"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].groupBySets(u => groupingSets((), u.id, (u.id, u.age))).map(u => u.?.id))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "GROUP BY",
                """    GROUPING SETS((), "t1"."id", ("t1"."id", "t1"."age"))"""
            )
        )

    test("groupingSets rejects aggregates"):
        assert(
            compileErrors("QueryCompiler.compile(from[User].groupBySets(u => groupingSets(sum(u.id))).map(u => count()))")
                .nonEmpty
        )