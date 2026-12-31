package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.test.StaticFixture.{lines, sql}

/**
 * Row-count inference for subqueries used as scalar expressions. A projection
 * over aggregates is single-row only when it references no outer column.
 */
class A2_SubquerySize extends munit.FunSuite:
    test("a plain projection is a multi-row subquery"):
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => p.id).asExpr))").contains("More than one row returned by a subquery used as an expression"))
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].filter(p => p.userId === u.id).map(p => p.title).asExpr))").contains("More than one row returned by a subquery used as an expression"))

    test("a projection over aggregates is a single-row subquery"):
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].filter(p => p.userId === u.id).map(_ => count()).asExpr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => sum(p.viewCount)).asExpr))"), "")

    test("aggregating an outer column keeps the subquery multi-row"):
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => count(u.id)).asExpr))").contains("More than one row returned by a subquery used as an expression"))
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => sum(u.age)).asExpr))").contains("More than one row returned by a subquery used as an expression"))
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => count(u.id) + count()).asExpr))"), "")

    test("a window function over an outer column keeps the subquery multi-row"):
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => count(u.id).over()).asExpr))").contains("More than one row returned by a subquery used as an expression"))
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => count().over(partitionBy(u.id))).asExpr))").contains("More than one row returned by a subquery used as an expression"))

    test("a grouped subquery is multi-row"):
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].groupBy(p => p.userId).map(p => (p.userId)).asExpr))").contains("More than one row returned by a subquery used as an expression"))
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].groupBy(p => p.userId).map(p => count()).asExpr))").contains("More than one row returned by a subquery used as an expression"))

    test("limiting the subquery to one row makes it usable as an expression"):
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => count(u.id)).take(1).asExpr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => p.id).take(1).asExpr))"), "")
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => p.id).take(2).asExpr))").contains("More than one row returned by a subquery used as an expression"))

    test("take keeps an already single-row subquery single-row"):
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => count()).take(0).asExpr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => count()).take(1).asExpr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => count()).take(5).asExpr))"), "")

    test("take on a multi-row subquery infers size from the row count"):
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => p.id).take(0).asExpr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => p.id).take(1).asExpr))"), "")
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => p.id).take(2).asExpr))").contains("More than one row returned by a subquery used as an expression"))
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => p.id).take(5).asExpr))").contains("More than one row returned by a subquery used as an expression"))

    test("an outer-column aggregate with a current-level expression is single-row"):
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => count(u.id) + count(p.id)).asExpr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => count(u.id + p.id)).asExpr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => sum(u.age + p.viewCount)).asExpr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].groupBy(u => (id = u.id, age = u.age)).having(u => ((u.id), (u.age)) === from[Post].map(p => (count((u.id)), count(p.id))).asExpr).map(u => ((id = u.id, age = u.age))))"), "")

    test("sorting a current-level aggregate subquery is single-row"):
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => count(u.id) + count(p.id)).sortBy(x => x).asExpr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => count(u.id) + count(p.id)).sortBy(x => x).sortBy(x => x).asExpr))"), "")

    test("an already single-row sorted subquery accepts ordering modifiers"):
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => count(u.id) + count(p.id)).sortBy(x => x).sortBy(x => x.desc).asExpr))"), "")

    test("sorting an outer-only aggregate subquery stays multi-row"):
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => from[Post].map(p => count(u.id)).sortBy(x => x).asExpr))").contains("More than one row returned by a subquery used as an expression"))

    test("a multi-row subquery is still valid under exists and in"):
        assertEquals(compileErrors("QueryCompiler.compile(from[User].filter(u => exists(from[Post].filter(p => p.userId === u.id).map(p => p.id))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].filter(u => u.id.in(from[Post].map(p => p.userId))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].filter(u => u.age > all(from[Post].map(p => p.viewCount))))"), "")

    test("a correlated aggregate subquery prints as a scalar select"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].map(u => from[Post].filter(p => p.userId === u.id).map(_ => count()).asExpr))),
            lines(
                "SELECT",
                "    (",
                "        SELECT",
                "            COUNT(*) AS \"c1\"",
                "        FROM",
                "            \"post\" AS \"t2\"",
                "        WHERE",
                "            \"t2\".\"user_id\" = \"t1\".\"id\"",
                "    ) AS \"c1\"",
                "FROM",
                "    \"user\" AS \"t1\""
            )
        )

    test("an outer column inside a limited subquery keeps its outer alias"):
        assertEquals(
            sql(QueryCompiler.compile(from[User].map(u => from[Post].map(_ => count(u.id)).take(1).asExpr))),
            lines(
                "SELECT",
                "    (",
                "        SELECT",
                "            COUNT(\"t1\".\"id\") AS \"c1\"",
                "        FROM",
                "            \"post\" AS \"t2\"",
                "        LIMIT 1",
                "    ) AS \"c1\"",
                "FROM",
                "    \"user\" AS \"t1\""
            )
        )