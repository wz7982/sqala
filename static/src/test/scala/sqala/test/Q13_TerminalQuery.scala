package sqala.test

import StaticFixture.*
import sqala.dialect.PostgresqlDialect
import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*

class Q13_TerminalQuery extends munit.FunSuite:
    case class User(id: Int, name: String, age: Int)
    case class Post(id: Int, userId: Int, title: String)

    test("compileCount flattens simple select queries and strips pagination"):
        val countQuery: Query[Long] = QueryCompiler.compileCount(
            from[User]
                .filter(u => u.age > 18)
                .sortBy(u => u.name)
                .take(5)
        )
        assertEquals(
            sql(countQuery),
            lines(
                "SELECT",
                """    COUNT(*) AS "c1"""",
                "FROM",
                """    "user" AS "t1"""",
                "WHERE",
                """    "t1"."age" > 18"""
            )
        )

    test("compileCount wraps grouped, aggregate and distinct queries"):
        val grouped = QueryCompiler.compileCount(
            from[User]
                .groupBy(u => u.age)
                .map(_ => count())
                .sortBy(c => c)
                .take(3)
        )
        assertEquals(
            sql(grouped),
            lines(
                "SELECT",
                """    COUNT(*) AS "c1"""",
                "FROM",
                "    (",
                "        SELECT",
                """            COUNT(*) AS "c1"""",
                "        FROM",
                """            "user" AS "t1"""",
                "        GROUP BY",
                """            "t1"."age"""",
                """    ) AS "t2""""
            )
        )

        val aggregated = sql(QueryCompiler.compileCount(from[User].map(_ => count())))
        assert(aggregated.contains("COUNT(*) AS \"c1\""), aggregated)
        assert(aggregated.contains(") AS \"t2\""), aggregated)

        val distinct = sql(QueryCompiler.compileCount(from[User].mapDistinct(u => u.name)))
        assert(distinct.contains("SELECT DISTINCT"), distinct)
        assert(distinct.contains(") AS \"t2\""), distinct)

    test("compileExists optimizes plain select queries without limit"):
        val existsQuery: Query[Boolean] = QueryCompiler.compileExists(
            from[User]
                .filter(u => u.age > 18)
                .sortBy(u => u.name)
        )
        val rendered = sql(existsQuery)
        assert(rendered.contains("EXISTS("), rendered)
        assert(rendered.contains("1 AS \"c1\""), rendered)
        assert(rendered.contains("LIMIT 1"), rendered)
        assert(!rendered.contains("ORDER BY"), rendered)

    test("compileExists keeps aggregate and non-select queries unchanged"):
        val aggregated = sql(QueryCompiler.compileExists(from[User].map(_ => count())))
        assert(aggregated.contains("EXISTS("), aggregated)
        assert(aggregated.contains("COUNT(*) AS \"c1\""), aggregated)
        assert(!aggregated.contains("LIMIT 1"), aggregated)

        val limited = sql(QueryCompiler.compileExists(from[User].take(5)))
        assert(limited.contains("LIMIT 5"), limited)
        assert(!limited.contains("LIMIT 1"), limited)

        val setQuery = sql(
            QueryCompiler.compileExists(
                from[User].map(u => u.id).unionAll(from[Post].map(p => p.id))
            )
        )
        assert(setQuery.contains("UNION ALL"), setQuery)
        assert(!setQuery.contains("LIMIT 1"), setQuery)