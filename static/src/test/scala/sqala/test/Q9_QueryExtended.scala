package sqala.test

import StaticFixture.*
import sqala.dialect.PostgresqlDialect
import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*
import sqala.static.dsl.table.*

import java.time.LocalDateTime

class Q9_QueryExtended extends munit.FunSuite:
    case class User(id: Int, name: String, age: Int, createdAt: LocalDateTime, score: Option[Long])
    case class Post(id: Int, userId: Int, title: String)

    test("locks compile for update and share variants"):
        assert(sql(QueryCompiler.compile(from[User].forUpdate)).endsWith("FOR UPDATE"))
        assert(sql(QueryCompiler.compile(from[User].forUpdateNoWait)).endsWith("FOR UPDATE NOWAIT"))
        assert(sql(QueryCompiler.compile(from[User].forUpdateSkipLocked)).endsWith("FOR UPDATE SKIP LOCKED"))
        assert(sql(QueryCompiler.compile(from[User].forShare)).endsWith("FOR SHARE"))
        assert(sql(QueryCompiler.compile(from[User].forShareNoWait)).endsWith("FOR SHARE NOWAIT"))
        assert(sql(QueryCompiler.compile(from[User].forShareSkipLocked)).endsWith("FOR SHARE SKIP LOCKED"))

    test("groupBy, grouping specs and having compile"):
        val grouped = sql(
            QueryCompiler.compile(
                from[Post]
                    .groupBy(p => p.userId)
                    .having(p => p.userId > 0)
                    .map(p => (p.userId, count()))
            )
        )
        assert(grouped.contains("GROUP BY\n    \"t1\".\"user_id\""))
        assert(grouped.contains("HAVING\n    \"t1\".\"user_id\" > 0"))

        val groupingExpr = sql(
            QueryCompiler.compile(
                from[User]
                    .groupBy(u => u.id)
                    .map(u => (grouping(u.id), count()))
            )
        )
        assert(groupingExpr.contains("GROUPING(\"t1\".\"id\")"))

        val sets = sql(
            QueryCompiler.compile(
                from[User]
                    .groupBySets(u => groupingSets((), u.id, (u.id, u.name)))
                    .map(u => (u.?.id, count()))
            )
        )
        assert(sets.contains("GROUPING SETS((), \"t1\".\"id\", (\"t1\".\"id\", \"t1\".\"name\"))"))

        val cubeQuery = sql(
            QueryCompiler.compile(
                from[User]
                    .groupBySets(u => cube(u.id, u.name))
                    .map(_ => count())
            )
        )
        assert(cubeQuery.contains("GROUP BY\n    CUBE(\"t1\".\"id\", \"t1\".\"name\")"))

    test("set operations and set sorting/paging compile"):
        val query = sql(
            QueryCompiler.compile(
                from[User]
                    .map(u => u.id)
                    .union(from[Post].map(p => p.userId))
                    .sortBy(x => x.desc)
                    .take(3)
                    .drop(1)
            )
        )
        assert(query.contains("UNION"))
        assert(query.contains("ORDER BY\n    \"c1\" DESC"))
        assert(query.contains("LIMIT 3 OFFSET 1"))

        val intersected = sql(
            QueryCompiler.compile(
                from[User]
                    .map(u => u.id)
                    .intersectAll(from[Post].map(p => p.userId))
            )
        )
        assert(intersected.contains("INTERSECT ALL"))

    test("casts, inlined literals, raw expressions, intervals and extracts compile"):
        val casts = sql(
            QueryCompiler.compile(
                from[User].map(u => (u.id.as[String], u.age.asInlinedExpr))
            )
        )
        assert(casts.contains("CAST(\"t1\".\"id\" AS VARCHAR)"))
        assert(casts.contains("\"t1\".\"age\""))

        val raw = sql(
            QueryCompiler.compile(
                from[User].filter(u => rawExpr"MATCH(${u.name}) AGAINST(${"x"})".as[Boolean])
            )
        )
        assert(raw.contains("(MATCH(\"t1\".\"name\") AGAINST('x'))"))

        val timeExpr = sql(
            QueryCompiler.compile(
                from[User].map(u => (u.createdAt + 1.day, u.createdAt.year))
            )
        )
        assert(timeExpr.contains("\"t1\".\"created_at\" + INTERVAL '1' DAY"))
        assert(timeExpr.contains("EXTRACT(YEAR FROM \"t1\".\"created_at\")"))

    test("window ranking and frame expressions compile"):
        val query = sql(
            QueryCompiler.compile(
                from[User].map(u =>
                    rank().over(
                        partitionBy(u.id).sortBy(u.age.desc).rowsBetween(
                            unboundedPreceding,
                            currentRow
                        )
                    )
                )
            )
        )
        assert(query.contains(
            "RANK() OVER (PARTITION BY \"t1\".\"id\" ORDER BY \"t1\".\"age\" DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)"
        ))

    test("allOf and anyOf compile mapped boolean conditions"):
        val allQuery = sql(
            QueryCompiler.compile(
                from[User].filter(u =>
                    allOf(List(1, 2))((i: Int) => u.id > i && u.age > i)
                )
            )
        )
        assert(allQuery.contains("""
"t1"."id" > 1 AND "t1"."age" > 1""".trim), allQuery)
        assert(allQuery.contains("""
"t1"."id" > 2 AND "t1"."age" > 2""".trim), allQuery)

        val runtimeValues = List(1, 2)
        val runtimeAll = sql(
            QueryCompiler.compile(
                from[User].filter(u =>
                    allOf(runtimeValues)((i: Int) => u.id > i && u.age > i)
                )
            )
        )
        assert(runtimeAll.contains("""
"t1"."id" > 1 AND "t1"."age" > 1""".trim), runtimeAll)
        assert(runtimeAll.contains("""
"t1"."id" > 2 AND "t1"."age" > 2""".trim), runtimeAll)

        val runtimeAny = sql(
            QueryCompiler.compile(
                from[User].filter(u =>
                    anyOf(runtimeValues)((i: Int) => u.id === i || u.age === i)
                )
            )
        )
        assert(runtimeAny.contains(""""t1"."id" = 1 OR "t1"."age" = 1 OR ("t1"."id" = 2 OR "t1"."age" = 2)"""), runtimeAny)

    test("allOf, anyOf and in reduce empty runtime collections to boolean literals"):
        val empty = List.empty[Int]
        val all = sql(
            QueryCompiler.compile(
                from[User].filter(u => allOf(empty)((i: Int) => u.id === i))
            )
        )
        assert(all.endsWith("WHERE\n    1 = 1"), all)
        val any = sql(
            QueryCompiler.compile(
                from[User].filter(u => anyOf(empty)((i: Int) => u.id === i))
            )
        )
        assert(any.endsWith("WHERE\n    1 = 0"), any)
        val inList = sql(
            QueryCompiler.compile(
                from[User].filter(u => u.id.in(empty))
            )
        )
        assert(inList.endsWith("WHERE\n    1 = 0"), inList)
        val emptyArray = Array.empty[Int]
        val inArray = sql(
            QueryCompiler.compile(
                from[User].filter(u => u.id.in(emptyArray))
            )
        )
        assert(inArray.endsWith("WHERE\n    1 = 0"), inArray)

    test("correlated subqueries, exists, quantified comparisons and scalar subqueries compile"):
        val existsQuery = sql(
            QueryCompiler.compile(
                from[User].filter(u =>
                    exists(from[Post].filter(p => p.userId === u.id).map(p => p.id))
                )
            )
        )
        assert(existsQuery.contains("EXISTS("))
        assert(existsQuery.contains("\"t2\".\"user_id\" = \"t1\".\"id\""))

        val inQuery = sql(
            QueryCompiler.compile(
                from[User].filter(u => u.id.in(from[Post].map(p => p.userId)))
            )
        )
        assert(inQuery.contains("IN ("))

        val anyQuery = sql(
            QueryCompiler.compile(
                from[User].filter(u => u.id === any(from[Post].map(p => p.userId)))
            )
        )
        assert(anyQuery.contains("= ANY("))

        val allQuery = sql(
            QueryCompiler.compile(
                from[User].filter(u => u.id > all(from[Post].map(p => p.userId)))
            )
        )
        assert(allQuery.contains("> ALL("))

        val scalarQuery = sql(
            QueryCompiler.compile(
                from[User].map(u =>
                    from[Post].filter(p => p.userId === u.id).map(p => max(p.id)).asExpr
                )
            )
        )
        assert(scalarQuery.contains("SELECT"), scalarQuery)
        assert(scalarQuery.contains(") AS \"c1\""), scalarQuery)
        assert(scalarQuery.contains("\"t2\".\"user_id\" = \"t1\".\"id\""), scalarQuery)

    test("outer joins make the nullable side optional"):
        val left = sql(
            QueryCompiler.compile(
                from[User].leftJoin[Post].on((u, p) => u.id === p.?.userId).map((u, p) => (u.name, p.?.title))
            )
        )
        assert(left.contains("LEFT OUTER JOIN \"post\" AS \"t2\""), left)
        assert(left.contains("\"t1\".\"id\" = \"t2\".\"user_id\""), left)
        assert(left.contains("\"t1\".\"name\" AS \"c1\""), left)
        assert(left.contains("\"t2\".\"title\" AS \"c2\""), left)

        val right = sql(
            QueryCompiler.compile(
                from[User].rightJoin[Post].on((u, p) => u.?.id === p.userId).map((u, p) => (u.?.name, p.title))
            )
        )
        assert(right.contains("RIGHT OUTER JOIN \"post\" AS \"t2\""), right)

        val full = sql(
            QueryCompiler.compile(
                from[User].fullJoin[Post].on((u, p) => u.?.id === p.?.userId).map((u, p) => (u.?.name, p.?.title))
            )
        )
        assert(full.contains("FULL OUTER JOIN \"post\" AS \"t2\""), full)

    test("Option map, flatMap and flatten compile optional fields"):
        val left = sql(
            QueryCompiler.compile(
                from[User].leftJoin[Post].on((u, p) => u.id === p.map(_.userId)).map((u, p) => (u.name, p.map(_.title)))
            )
        )
        assert(left.contains("LEFT OUTER JOIN \"post\" AS \"t2\""), left)
        assert(left.contains("\"t1\".\"id\" = \"t2\".\"user_id\""), left)
        assert(left.contains("\"t2\".\"title\" AS \"c2\""), left)

        val sets = sql(
            QueryCompiler.compile(
                from[User]
                    .groupBySets(u => groupingSets((), u.id, (u.id, u.name)))
                    .map(u => (u.map(_.id), count()))
            )
        )
        assert(sets.contains("GROUPING SETS"), sets)
        assert(sets.contains("\"t1\".\"id\" AS \"c1\""), sets)

        val optionalFields = sql(
            QueryCompiler.compile(
                from[Post].leftJoin[User].on((p, u) => p.userId === u.map(_.id)).map((p, u) =>
                    (
                        u.flatMap(_.score),
                        u.map(_.score).flatten,
                        u.map(_.id).map(_ + 1)
                    )
                )
            )
        )
        assert(optionalFields.contains("\"t2\".\"score\" AS \"c1\""), optionalFields)
        assert(optionalFields.contains("\"t2\".\"score\" AS \"c2\""), optionalFields)
        assert(optionalFields.contains("\"t2\".\"id\" + 1 AS \"c3\""), optionalFields)

    test("lateral joins compile subqueries with correlations"):
        val inner = sql(
            QueryCompiler.compile(
                from[User].joinLateral((u: User) =>
                        (from[Post]: TableQuery[Post])
                            .filter((p: Post) => p.userId === u.id)
                            .map((p: Post) => p.title)
                    ).on((_, _) => true).map((u, title) => (u.name, title))
            )
        )
        assert(inner.contains("INNER JOIN LATERAL ("), inner)
        assert(inner.contains("\"t2\".\"user_id\" = \"t1\".\"id\""), inner)
        assert(inner.contains(") AS \"t3\" ON TRUE"), inner)
        assert(inner.contains("\"t3\".\"c1\" AS \"c2\""), inner)

        val left = sql(
            QueryCompiler.compile(
                from[User].leftJoinLateral[SelectQuery[String]]((u: User) =>
                        (from[Post]: TableQuery[Post])
                            .filter((p: Post) => p.userId === u.id)
                            .map((p: Post) => p.title)
                    ).on((_, _) => true).map((u, title) => (u.name, title))
            )
        )
        assert(left.contains("LEFT OUTER JOIN LATERAL ("), left)
        assert(left.contains(") AS \"t3\" ON TRUE"), left)

        val cross = sql(
            QueryCompiler.compile(
                from[User].crossJoinLateral((u: User) =>
                        (from[Post]: TableQuery[Post])
                            .filter((p: Post) => p.userId === u.id)
                            .map((p: Post) => p.title)
                    ).map((u, title) => (u.name, title))
            )
        )
        assert(cross.contains("CROSS JOIN LATERAL ("), cross)
        assert(!cross.contains(" ON TRUE"), cross)

    test("sibling queries use independent canonical callback scopes"):
        final case class LeftScope(id: Int, label: String)
        final case class RightScope(age: Int, title: String)
        val query = sql(
            QueryCompiler.compile(
                from[LeftScope]
                    .groupBySets(u => groupingSets(u.id))
                    .map(u => u.?.id)
                    .union(
                        from[RightScope]
                            .groupBySets(v => groupingSets(v.age))
                            .map(v => v.?.age)
                    )
            )
        )
        assert(query.contains("GROUPING SETS"), query)
        assert(query.contains("GROUP BY"), query)