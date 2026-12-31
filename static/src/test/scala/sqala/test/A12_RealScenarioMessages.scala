package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.test.StaticFixture.*

/**
 * Real-scenario checks that conversion and semantic messages surface
 * through the public DSL: projecting, filtering, sorting, grouping or
 * joining an unsupported value must report a clear diagnostic instead
 * of raw implicit noise.
 */
class A12_RealScenarioMessages extends munit.FunSuite:
    private def check(errors: String, msg: String): Unit =
        assert(errors.contains(msg), s"expected message: $msg, got:\n$errors")

    test("map rejects unsupported projections with the projection message"):
        check(
            compileErrors("QueryCompiler.compile(from[User].map(u => new Thread))"),
            "Expression of type java.lang.Thread cannot be converted to a SQL value for `map`"
        )
        check(
            compileErrors("QueryCompiler.compile(from[User].map(u => (u.id, new Thread)))"),
            "Tuple expression of type scala.Tuple2[scala.Int, java.lang.Thread] cannot be converted to SQL values for `map`"
        )
        check(
            compileErrors("QueryCompiler.compile(from[User].mapDistinct(u => new Thread))"),
            "Expression of type java.lang.Thread cannot be converted to a SQL value for `mapDistinct`"
        )

    test("mapDistinct accepts bare scalar projections"):
        assertEquals(compileErrors("QueryCompiler.compile(from[User].mapDistinct(u => 1))"), "")

    test("filter, having and on reject unsupported predicates with the expression message"):
        check(
            compileErrors("QueryCompiler.compile(from[User].filter(u => new Thread))"),
            "Type Thread cannot be converted to SQL boolean."
        )
        check(
            compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.id).having(u => new Thread).map(u => count()))"),
            "Type Thread cannot be converted to SQL boolean."
        )
        check(
            compileErrors("QueryCompiler.compile(from[User].join[Post].on((u, p) => new Thread))"),
            "Type Thread cannot be converted to SQL boolean."
        )

    test("comparison rejects unsupported operands with the comparison message"):
        check(
            compileErrors("QueryCompiler.compile(from[User].filter(u => u.id === new Thread))"),
            "Cannot compare types Int and Thread"
        )

    test("sortBy rejects unsupported keys with the sort message"):
        check(
            compileErrors("QueryCompiler.compile(from[User].sortBy(u => new Thread))"),
            "Expression of type java.lang.Thread cannot be converted to a SQL value for `sortBy`"
        )
        check(
            compileErrors("QueryCompiler.compile(from[User].mapDistinct(u => u.id).sortBy(x => new Thread))"),
            "Expression of type java.lang.Thread cannot be converted to a SQL value for `sortBy`"
        )
        check(
            compileErrors("QueryCompiler.compile(from[User].groupBy(u => u.id).sortBy(u => new Thread).map(u => count()))"),
            "Expression of type java.lang.Thread cannot be converted to a SQL value for `sortBy`"
        )
        check(
            compileErrors("QueryCompiler.compile(from[User].map(u => count().over(sortBy(new Thread))))"),
            "Expression of type java.lang.Thread cannot be converted to a SQL value"
        )

    test("groupBy rejects unsupported keys with the grouping message"):
        check(
            compileErrors("QueryCompiler.compile(from[User].groupBy(u => new Thread).map(u => count()))"),
            "Expression of type java.lang.Thread cannot be converted to a SQL value for `groupBy`"
        )

    test("partitionBy rejects unsupported keys with the partition message"):
        check(
            compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(new Thread))))"),
            "Expression of type java.lang.Thread cannot be converted to a SQL value"
        )

    test("from and joins reject unsupported sources with the table message"):
        check(
            compileErrors("QueryCompiler.compile(from(new Thread))"),
            "Type Thread cannot be converted to a table."
        )
        check(
            compileErrors("QueryCompiler.compile(from[User].join(new Thread))"),
            "Type Thread cannot be converted to a table."
        )
        check(
            compileErrors("QueryCompiler.compile(from[User].leftJoin(new Thread))"),
            "Type Thread cannot be converted to a table."
        )

    test("supported projections compile and print"):
        assert(sql(QueryCompiler.compile(from[User].map(u => u.id))).contains("SELECT"))

    test("unsupported sources abort the metadata macro without a stack trace"):
        assert(!compileErrors("QueryCompiler.compile(from(new Thread))").contains("NoSuchElementException"))
        assert(!compileErrors("QueryCompiler.compile(from[User].join(new Thread))").contains("NoSuchElementException"))
        assert(!compileErrors("QueryCompiler.compile(from[User].leftJoin(new Thread))").contains("NoSuchElementException"))

    test("cascade failures report conversion messages instead of raw implicit noise"):
        val compare = compileErrors("QueryCompiler.compile(from[User].filter(u => u.id === new Thread))")
        check(compare, "Cannot compare types Int and Thread")
        assert(!compare.contains("No given instance"))
        val partition = compileErrors("QueryCompiler.compile(from[User].map(u => count().over(partitionBy(new Thread))))")
        check(partition, "Expression of type java.lang.Thread cannot be converted to a SQL value")
        assert(!partition.contains("No given instance"))
        val overSort = compileErrors("QueryCompiler.compile(from[User].map(u => count().over(sortBy(new Thread))))")
        check(overSort, "Expression of type java.lang.Thread cannot be converted to a SQL value")
        assert(!overSort.contains("No given instance"))