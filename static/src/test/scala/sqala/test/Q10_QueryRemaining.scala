package sqala.test

import StaticFixture.*
import sqala.dialect.PostgresqlDialect
import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*

class Q10_QueryRemaining extends munit.FunSuite:
    case class User(id: Int, name: String, age: Int, parentId: Option[Int])
    case class Post(id: Int, userId: Int, title: String)

    test("withQuery defines a single common table expression"):
        val query = sql(
            QueryCompiler.compile(
                withQuery(from[User])
                    .query(q => from(q).filter(r => r.id > 1).map(r => r.name))
            )
        )
        assert(query.startsWith("WITH"), query)
        assert(query.contains("\"cte1\"(\"c1\", \"c2\", \"c3\", \"c4\") AS ("), query)
        assert(query.contains("\"user\" AS \"t1\""), query)
        assert(query.contains("\"cte1\" AS \"t2\""), query)
        assert(query.contains("\"t2\".\"c2\" AS \"c1\""), query)

    test("withQuery chains add and query with multiple CTEs and a join"):
        val query = sql(
            QueryCompiler.compile(
                withQuery(from[User])
                    .add(_ => from[Post])
                    .query((q1, q2) =>
                        from(q1).join(q2).on((u, p) => u.id === p.userId)
                            .map((u, p) => (u.name, p.title))
                    )
            )
        )
        assert(query.contains("\"cte1\"(\"c1\", \"c2\", \"c3\", \"c4\") AS ("), query)
        assert(query.contains("\"cte2\"(\"c1\", \"c2\", \"c3\") AS ("), query)
        assert(query.contains("\"cte1\" AS \"t3\""), query)
        assert(query.contains("\"cte2\" AS \"t4\""), query)
        assert(query.contains("\"t3\".\"c2\" AS \"c1\""), query)
        assert(query.contains("\"t4\".\"c3\" AS \"c2\""), query)

    test("connectBy builds seed and recursive step"):
        val query = sql(
            QueryCompiler.compile(
                from[User]
                    .connectBy((u, prior) => u.parentId === prior.id)
                    .startWith(u => u.parentId.isEmpty)
                    .map((u, level) => (u.name, level))
            )
        )
        assert(query.startsWith("WITH RECURSIVE"), query)
        assert(query.contains("\"cte1\"(\"c1\", \"c2\", \"c3\", \"c4\", \"c5\") AS ("), query)
        assert(query.contains("\"t1\".\"parent_id\" = \"t2\".\"c1\""), query)
        assert(query.contains("INNER JOIN \"cte1\" AS \"t2\""), query)
        assert(query.contains("\"t2\".\"c5\" + 1 AS \"c5\""), query)
        assert(query.contains("\"t3\".\"c2\" AS \"c1\""), query)
        assert(query.contains("\"t3\".\"c5\" AS \"c2\""), query)

    test("connectBy applies pre-filter, maxDepth and preMap"):
        val filtered = sql(
            QueryCompiler.compile(
                from[User]
                    .filter(u => u.id > 0)
                    .connectBy((u, prior) => u.parentId === prior.id)
                    .startWith(u => u.parentId.isEmpty)
                    .maxDepth(5)
                    .map((u, level) => (u.name, level))
            )
        )
        assert(filtered.contains("\"t1\".\"id\" > 0 AND \"t1\".\"parent_id\" IS NULL"), filtered)
        assert(filtered.contains("WHERE\n            \"t1\".\"id\" > 0"), filtered)
        assert(filtered.contains("AND \"t2\".\"c5\" <= 5"), filtered)

        val premapped = sql(
            QueryCompiler.compile(
                from[User]
                    .connectBy((u, prior) => u.parentId === prior.id)
                    .startWith(u => u.parentId.isEmpty)
                    .preMap(u => (id = u.id, name = u.name))((u, _, _) => (id = u.id, name = u.name))
                    .map((u, level) => (u.id, u.name, level))
            )
        )
        assert(premapped.contains("\"cte1\"(\"c1\", \"c2\", \"c3\") AS ("), premapped)
        assert(premapped.contains("\"t1\".\"id\" AS \"c1\""), premapped)
        assert(premapped.contains("\"t1\".\"name\" AS \"c2\""), premapped)
        assert(premapped.contains("\"t2\".\"c3\" + 1 AS \"c3\""), premapped)
        assert(premapped.contains("\"t3\".\"c1\" AS \"c1\""), premapped)
        assert(premapped.contains("\"t3\".\"c3\" AS \"c3\""), premapped)

    test("connectBy accepts a single subquery source"):
        val query = sql(
            QueryCompiler.compile(
                from(
                    from[User]
                        .filter(u => u.id > 0)
                        .map(u => (id = u.id, parentId = u.parentId, name = u.name))
                )
                    .connectBy((u, prior) => u.parentId === prior.id)
                    .startWith(u => u.parentId.isEmpty)
                    .map((u, level) => (u.name, level))
            )
        )
        assert(query.contains("\"cte1\"(\"c1\", \"c2\", \"c3\", \"c4\") AS ("), query)
        assert(query.contains("\"user\" AS \"t1\""), query)
        assert(query.contains("\"t1\".\"parent_id\" AS \"c2\""), query)
        assert(query.contains(") AS \"t2\""), query)
        assert(query.contains("\"t2\".\"c2\" IS NULL"), query)
        assert(query.contains("INNER JOIN \"cte1\" AS \"t3\" ON \"t2\".\"c2\" = \"t3\".\"c1\""), query)
        assert(query.contains("\"cte1\" AS \"t4\""), query)

    test("connectBy uses the maximum of multiple maxDepth calls"):
        val query = sql(
            QueryCompiler.compile(
                from[User]
                    .connectBy((u, prior) => u.parentId === prior.id)
                    .startWith(u => u.parentId.isEmpty)
                    .maxDepth(5)
                    .maxDepth(10)
                    .maxDepth(3)
                    .map((u, level) => (u.name, level))
            )
        )
        assert(query.contains("\"t2\".\"c5\" <= 10"), query)
        assert(!query.contains("\"t2\".\"c5\" <= 3"), query)
        assert(!query.contains("\"t2\".\"c5\" <= 5"), query)

    test("preMap can accumulate carried values through the prior row"):
        val query = sql(
            QueryCompiler.compile(
                from[User]
                    .connectBy((u, prior) => u.parentId === prior.id)
                    .startWith(u => u.parentId.isEmpty)
                    .preMap(u => (id = u.id, root = u.id))((u, prior, _) => (id = u.id, root = prior.root))
                    .map((u, level) => (u.id, u.root, level))
            )
        )
        assert(query.contains("\"cte1\"(\"c1\", \"c2\", \"c3\") AS ("), query)
        assert(query.contains("\"t2\".\"c2\" AS \"c2\""), query)
        assert(query.contains("\"t3\".\"c2\" AS \"c2\""), query)

    test("withQuery supports sorting, paging and use as a subquery source"):
        val sorted = sql(
            QueryCompiler.compile(
                withQuery(from[User])
                    .add(_ => from[Post])
                    .query((q1, _) => from(q1))
                    .sortBy(u => u.id.desc)
                    .drop(2)
                    .take(5)
            )
        )
        assert(sorted.contains("ORDER BY\n    \"t3\".\"c1\" DESC"), sorted)
        assert(sorted.contains("LIMIT 5 OFFSET 2"), sorted)

        val nested = sql(
            QueryCompiler.compile(
                from(
                    withQuery(from[User])
                        .query(q => from(q).filter(u => u.id > 1))
                ).map(u => u.name)
            )
        )
        assert(nested.contains("WITH"), nested)
        assert(nested.contains("\"cte1\" AS \"t2\""), nested)
        assert(nested.contains(") AS \"t3\""), nested)

    test("window functions support empty over clauses and value offsets"):
        val query = sql(
            QueryCompiler.compile(
                from[User].map(u =>
                    (
                        rowNumber().over(),
                        firstValue(u.name).over(partitionBy(u.id).sortBy(u.age)),
                        lagIgnoreNulls(u.age, 2, 0).over(partitionBy(u.id).sortBy(u.id)),
                        nthValueFromLastIgnoreNulls(u.name, 2).over(partitionBy(u.id).sortBy(u.id))
                    )
                )
            )
        )
        assert(query.contains("ROW_NUMBER() OVER ()"), query)
        assert(query.contains("FIRST_VALUE(\"t1\".\"name\") OVER (PARTITION BY \"t1\".\"id\" ORDER BY \"t1\".\"age\" ASC)"), query)
        assert(query.contains("LAG(\"t1\".\"age\", 2, 0) IGNORE NULLS OVER (PARTITION BY \"t1\".\"id\" ORDER BY \"t1\".\"id\" ASC)"), query)
        assert(query.contains("NTH_VALUE(\"t1\".\"name\", 2) FROM LAST IGNORE NULLS OVER (PARTITION BY \"t1\".\"id\" ORDER BY \"t1\".\"id\" ASC)"), query)

    test("recursive query supports ordering and paging on the final select"):
        val query = sql(
            QueryCompiler.compile(
                from[User]
                    .connectBy((u, prior) => u.parentId === prior.id)
                    .startWith(u => u.parentId.isEmpty)
                    .map((u, level) => (u.name, level))
                    .sortBy((name, _) => name.asc)
                    .drop(1)
                    .take(2)
            )
        )
        assert(query.contains("ORDER BY\n    \"t3\".\"c2\" ASC"), query)
        assert(query.contains("LIMIT 2 OFFSET 1"), query)

    test("successive take and drop calls follow the previous limit semantics"):
        val smallerTake = sql(
            QueryCompiler.compile(from[User].map(u => u.id).take(1).take(2))
        )
        assert(smallerTake.endsWith("LIMIT 1"), smallerTake)
        val smallerTakeReverse = sql(
            QueryCompiler.compile(from[User].map(u => u.id).take(2).take(1))
        )
        assert(smallerTakeReverse.endsWith("LIMIT 1"), smallerTakeReverse)
        val accumulatedDrop = sql(
            QueryCompiler.compile(from[User].map(u => u.id).drop(1).drop(2))
        )
        assert(accumulatedDrop.endsWith("OFFSET 3"), accumulatedDrop)
        val combined = sql(
            QueryCompiler.compile(from[User].map(u => u.id).take(2).drop(1).drop(2).take(5))
        )
        assert(combined.endsWith("LIMIT 2 OFFSET 3"), combined)
        val takeAfterTies = sql(
            QueryCompiler.compile(
                from[User].map(u => u.id).sortBy(x => x.asc).takeWithTies(5).take(1)
            )
        )
        assert(takeAfterTies.endsWith("LIMIT 1"), takeAfterTies)
        val tiesAfterTake = sql(
            QueryCompiler.compile(
                from[User].map(u => u.id).sortBy(x => x.asc).take(2).takeWithTies(5)
            )
        )
        assert(tiesAfterTake.endsWith("FETCH NEXT 2 ROWS WITH TIES"), tiesAfterTake)

    test("allOf, anyOf and in support runtime lists and empty lists"):
        val values = List(1, 2)
        val allQuery = sql(
            QueryCompiler.compile(
                from[User].filter(u => allOf(values)(i => u.id > i))
            )
        )
        assert(allQuery.contains("\"t1\".\"id\" > 1"), allQuery)
        assert(allQuery.contains("\"t1\".\"id\" > 2"), allQuery)

        val anyQuery = sql(
            QueryCompiler.compile(
                from[User].filter(u => anyOf(values)(i => u.id > i))
            )
        )
        assert(anyQuery.contains("\"t1\".\"id\" > 1"), anyQuery)
        assert(anyQuery.contains("\"t1\".\"id\" > 2"), anyQuery)

        val emptyAll = sql(
            QueryCompiler.compile(
                from[User].filter(u => allOf(List.empty[Int])(i => u.id > i))
            )
        )
        assert(emptyAll.contains("1 = 1"), emptyAll)
        assert(!emptyAll.contains("TRUE"), emptyAll)

        val emptyAny = sql(
            QueryCompiler.compile(
                from[User].filter(u => anyOf(List.empty[Int])(i => u.id > i))
            )
        )
        assert(emptyAny.contains("1 = 0"), emptyAny)
        assert(!emptyAny.contains("FALSE"), emptyAny)

        val inList = sql(
            QueryCompiler.compile(
                from[User].filter(u => u.id.in(values))
            )
        )
        assert(inList.contains("\"t1\".\"id\" IN (1, 2)"), inList)

        val emptyIn = sql(
            QueryCompiler.compile(
                from[User].filter(u => u.id.in(List.empty[Int]))
            )
        )
        assert(emptyIn.contains("1 = 0"), emptyIn)
        assert(!emptyIn.contains("FALSE"), emptyIn)

    test("top-level sortBy defines a window ordering without partitioning"):
        val query = sql(
            QueryCompiler.compile(
                from[User].map(u =>
                    (
                        r = rank().over(sortBy(u.id.desc)),
                        c = count().over(sortBy(u.age).rows(currentRow))
                    )
                )
            )
        )
        assert(query.contains("RANK() OVER (ORDER BY \"t1\".\"id\" DESC)"), query)
        assert(query.contains("COUNT(*) OVER (ORDER BY \"t1\".\"age\" ASC ROWS CURRENT ROW)"), query)

    test("values table source compiles from a sequence"):
        val users = List(User(1, "Alice", 20, None), User(2, "Bob", 30, Some(1)))
        val query = sql(
            QueryCompiler.compile(
                from(users)
                    .filter(u => u.age > 18)
                    .map(u => (u.id, u.name))
            )
        )
        assert(query.contains("VALUES (1, 'Alice', 20, CAST(NULL AS INTEGER)), (2, 'Bob', 30, 1)"), query)
        assert(query.contains(") AS \"t1\"(\"id\", \"name\", \"age\", \"parent_id\")"), query)
        assert(query.contains("\"t1\".\"age\" > 18"), query)

    test("cross join table source compiles as a cross join"):
        val query = sql(
            QueryCompiler.compile(
                from[User].crossJoin[Post]
                    .filter((u, p) => u.id === p.userId)
                    .map((u, p) => (u.name, p.title))
            )
        )
        assert(query.contains("\"user\" AS \"t1\""), query)
        assert(query.contains("CROSS JOIN \"post\" AS \"t2\""), query)
        assert(query.contains("\"t1\".\"id\" = \"t2\".\"user_id\""), query)