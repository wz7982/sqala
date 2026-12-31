package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.test.StaticFixture.{lines, messages, sql}

/**
 * The intuitive `==` and `!=` operators on `Expr`: same sql and typing
 * rules as `===` and `<>`, the value-on-left and tuple fallbacks rejected
 * by universal equality, and the `WindowPart` interception. `===` and `<>`
 * remain available and produce identical sql.
 */
class A13_EqualityOperators extends munit.FunSuite:
    test("== and != print the same sql as === and <>"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].filter(w => w.id == 1))),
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
                """    "t1"."id" = 1"""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => (a = w.id == 1, b = w.id != 1)))),
            lines(
                "SELECT",
                """    "t1"."id" = 1 AS "c1",""",
                """    "t1"."id" <> 1 AS "c2"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].filter(w => w.id == 1))),
            sql(QueryCompiler.compile(from[Wide].filter(w => w.id === 1)))
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].filter(w => w.id != 1))),
            sql(QueryCompiler.compile(from[Wide].filter(w => w.id <> 1)))
        )

    test("== works in a join condition"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].join[Post].on((u, p) => u.id == p.userId).map((u, p) => (u.name, p.title)))),
            lines(
                "SELECT",
                """    "t1"."name" AS "c1",""",
                """    "t2"."title" AS "c2"""",
                "FROM",
                """    "user" AS "t1"""",
                """    INNER JOIN "post" AS "t2" ON "t1"."id" = "t2"."user_id""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[User].join[Post].on((u, p) => u.id != p.userId).map((u, p) => (u.name, p.title)))),
            lines(
                "SELECT",
                """    "t1"."name" AS "c1",""",
                """    "t2"."title" AS "c2"""",
                "FROM",
                """    "user" AS "t1"""",
                """    INNER JOIN "post" AS "t2" ON "t1"."id" <> "t2"."user_id""""
            )
        )

    test("== accepts a scalar subquery operand"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].filter(w => w.score == (from[Wide].map(x => max(x.id)).asExpr: Option[Int])))),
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
                """    "t1"."score" IS NOT DISTINCT FROM (""",
                "        SELECT",
                """            MAX("t2"."id") AS "c1"""",
                "        FROM",
                """            "wide" AS "t2"""",
                "    )"
            )
        )

    test("== accepts every operand form that === accepts"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id == 1))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id == 1L))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id == 1.0))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id == Option(1)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id == w.id))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id == w.score))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.score == w.id))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id == w.id + 1))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id == (from[Wide].map(x => max(x.id)).asExpr: Option[Int])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id == any(from[Wide].map(x => x.id))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id == all(from[Wide].map(x => x.id))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name == \"x\"))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.flag == true))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.birth == \"2026-01-01\"))"), "")

    test("!= follows the same operand rules"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id != 1L))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id != Option(1)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id != w.score))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id != (from[Wide].map(x => max(x.id)).asExpr: Option[Int])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id != any(from[Wide].map(x => x.id))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name != \"x\"))"), "")

    test("== and != reject mismatched types with the same message"):
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id == \"x\"))").contains("cannot be compared with == or !="))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id == true))").contains("cannot be compared with == or !="))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id == w.name))").contains("cannot be compared with == or !="))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id == from[Wide].map(x => max(x.name)).asExpr))").contains("cannot be compared with == or !="))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id != \"x\"))").contains("cannot be compared with == or !="))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id != w.name))").contains("cannot be compared with == or !="))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id != any(from[Wide].map(x => x.name))))").contains("cannot be compared with == or !="))

    test("a value on the left compiles symmetrically"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].filter(w => 1 == w.id))),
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
                """    1 = "t1"."id""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].filter(w => 1 != w.id))),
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
                """    1 <> "t1"."id""""
            )
        )

    test("tuples support ===, <>, == and !="):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (w.id, w.name) === (1, \"x\")))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (w.id, w.name) <> (1, \"x\")))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (w.id, w.name) == (1, \"x\")))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (w.id, w.name) != (1, \"x\")))"), "")

    test("window functions without over are intercepted"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => rank() == 1))")),
            List("Window function requires an `over` call.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => rank() != 1))")),
            List("Window function requires an `over` call.")
        )
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => count().over() == 1L))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => count().over() != 1L))"), "")

    test("aggregates compare under the same grouping rules"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].groupBy(w => w.id).having(w => sum(w.id) == 1).map(w => count()))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].groupBy(w => w.id).map(w => (w.id) == sum(w.id)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => count() == 1))"), "")
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => count() == w.id))").contains("must appear in `groupBy` or be used in an aggregate function"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id != sum(w.id)))").contains("must appear in `groupBy` or be used in an aggregate function"))