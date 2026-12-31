package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.test.StaticFixture.{messages, sql}

/**
 * Compile-time semantic rules. Every rejection is a macro error, so the
 * assertion is on the compiler diagnostic rather than on a runtime throw.
 * The expected diagnostic must come first, so an unrelated given-search
 * failure cannot mask the rule under test.
 */
class A1_Semantic extends munit.FunSuite:
    test("an aggregate may appear in a projection"):
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => count()))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => count(u.id)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => sum(u.age)))"), "")

    test("an aggregate may be promoted to a window function"):
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => count().over()))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => count(u.id).over()))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.age))))"), "")

    test("a window specification may itself contain aggregates"):
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(count()))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(sum(u.age)))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(count()).sortBy(count()))))"), "")
        assert(sql(QueryCompiler.compile(from[User].map(_ => count().over(partitionBy(count()))))).contains("COUNT(*) OVER (PARTITION BY COUNT(*))"))

    test("aggregates may nest when the result is promoted to a window function"):
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => count(count()).over()))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => sum(count(u.id)).over()))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => count(count()).over(partitionBy(count()))))"), "")
        assert(sql(QueryCompiler.compile(from[User].map(_ => count(count()).over()))).contains("COUNT(COUNT(*)) OVER ()"))

    test("aggregates may not nest without a window promotion"):
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => count(count())))").contains("Aggregate function calls cannot be nested"))
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => sum(count(u.id))))").contains("Aggregate function calls cannot be nested"))
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => count(sum(u.age) + 1)))").contains("Aggregate function calls cannot be nested"))

    test("an aggregate may not contain a window function"):
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => count(count().over())))").contains("Aggregate function calls cannot contain window function calls"))
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => sum(rowNumber().over())))").contains("Aggregate function calls cannot contain window function calls"))

    test("a window function may not nest in another window specification"):
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(count().over()))))").contains("Window function calls cannot be nested"))

    test("over is only available on aggregate and window functions"):
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => u.id.over()))").contains("`over` specified, but this expression is not a window function or an aggregate function"))
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => count().over().over()))").contains("`over` specified, but this expression is not a window function or an aggregate function"))

    test("aggregates and windows are rejected in filter"):
        assert(compileErrors("QueryCompiler.compile(from[User].filter(u => count() > 1))").contains("Aggregate functions are not allowed in `filter`"))
        assert(compileErrors("QueryCompiler.compile(from[User].filter(u => count().over() > 1))").contains("Window functions are not allowed in `filter`"))

    test("aggregates and windows are rejected in groupBy"):
        assert(compileErrors("QueryCompiler.compile(from[User].groupBy(u => count()).map(u => count()))").contains("Aggregate functions are not allowed in `groupBy`"))
        assert(compileErrors("QueryCompiler.compile(from[User].groupBy(u => count().over()).map(u => count()))").contains("Window functions are not allowed in `groupBy`"))

    test("aggregates and windows are rejected in a join condition"):
        assert(compileErrors("QueryCompiler.compile(from[User].join[Post].on((u, p) => count() > p.id))").contains("Aggregate functions are not allowed in `on`"))
        assert(compileErrors("QueryCompiler.compile(from[User].join[Post].on((u, p) => count().over() > p.id))").contains("Window functions are not allowed in `on`"))

    test("aggregates and windows are rejected in a delete or update predicate"):
        assert(compileErrors("QueryCompiler.compile(delete[User].where(u => count() > 1))").contains("Aggregate functions are not allowed in `where`"))
        assert(compileErrors("QueryCompiler.compile(update[User].set(u => u.name := u.name).where(u => count().over() > 1))").contains("Window functions are not allowed in `where`"))

    test("an ungrouped column is rejected after groupBy"):
        assert(compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => u.name))").contains("must appear in `groupBy` or be used in an aggregate function"))
        assertEquals(compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => count(u.name)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => ((u.age), count())))"), "")

    test("a window specification may not reference an ungrouped column"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => count().over(partitionBy(u.name))))")),
            List("Window function calls cannot contain ungrouped column references.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.age).sortBy(u => count().over(partitionBy(u.name))).map(u => count()))")),
            List("Window function calls cannot contain ungrouped column references.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => count().over(partitionBy(u.name, u.name))))")),
            List("Window function calls cannot contain ungrouped column references.")
        )
        assertEquals(compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => count().over(partitionBy((u.age)))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => count().over(partitionBy(count()))))"), "")

    test("a window function is rejected in having"):
        assert(compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.age).having(u => count().over() > 1).map(u => count()))").contains("Window functions are not allowed in `having`"))
        assertEquals(compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.age).having(u => count(u.id) > 1).map(u => count()))"), "")

    test("an aggregate may not consume an ungrouped column of an outer query"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => from[Post].map(p => count(u.name)).asExpr))")),
            List("Aggregate functions cannot reference ungrouped columns from an outer query.")
        )
        assert(compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => from[Post].map(p => count(u.name)).take(1).asExpr))").contains("Aggregate functions cannot reference ungrouped columns from an outer query"))

    test("a grouped sort accepts aggregates and rejects ungrouped columns"):
        assertEquals(compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.age).sortBy(u => count(u.id)).map(u => (u.age, count())))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.age).sortBy(u => u.age.desc).map(u => (u.age, count())))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.age).sortBy(u => count().over()).map(u => count()))"), "")
        assert(compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.age).sortBy(u => u.name).map(u => count()))").contains("must appear in `groupBy` or be used in an aggregate function"))
        assert(compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.age).sortBy(u => count(count())).map(u => count()))").contains("Aggregate function calls cannot be nested"))

    test("a plain sort accepts windows but not bare aggregates"):
        assertEquals(compileErrors("QueryCompiler.compile(from[User].sortBy(u => count().over()))"), "")
        assert(compileErrors("QueryCompiler.compile(from[User].sortBy(u => count()))").contains("Aggregate functions are not allowed in `sortBy`"))

    test("a frame must start before it ends"):
        assert(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(currentRow, unboundedPreceding))))").contains("Frame starting from `currentRow` cannot end at `unboundedPreceding`"))
        assertEquals(compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).sortBy(u.id).rowsBetween(unboundedPreceding, currentRow))))"), "")