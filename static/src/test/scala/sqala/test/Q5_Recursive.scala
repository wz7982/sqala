package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given

/**
 * Hierarchical queries. `connectBy` builds a recursive CTE whose seed is
 * the `startWith` predicate and whose step joins the prior level, carrying
 * a depth counter that the projection receives as its second argument.
 */
class Q5_Recursive extends munit.FunSuite:
    import StaticFixture.*

    test("connectBy builds a seed and a recursive step"):
        assertEquals(
            sql(QueryCompiler.compile(from[Node].connectBy((n, prior) => n.parentId === prior.id).startWith(n => n.parentId.isEmpty).map((n, l) => (n.name, l)))),
            lines(
                "WITH RECURSIVE",
                """"cte1"("c1", "c2", "c3", "c4") AS (""",
                "    (",
                "        SELECT",
                """            "t1"."id" AS "c1",""",
                """            "t1"."parent_id" AS "c2",""",
                """            "t1"."name" AS "c3",""",
                """            1 AS "c4"""",
                "        FROM",
                """            "node" AS "t1"""",
                "        WHERE",
                """            "t1"."parent_id" IS NULL""",
                "    )",
                "    UNION ALL",
                "    (",
                "        SELECT",
                """            "t1"."id" AS "c1",""",
                """            "t1"."parent_id" AS "c2",""",
                """            "t1"."name" AS "c3",""",
                """            "t2"."c4" + 1 AS "c4"""",
                "        FROM",
                """            "node" AS "t1"""",
                """            INNER JOIN "cte1" AS "t2" ON "t1"."parent_id" = "t2"."c1"""",
                "    )",
                ")",
                "SELECT",
                """    "t3"."c3" AS "c1",""",
                """    "t3"."c4" AS "c2"""",
                "FROM",
                """    "cte1" AS "t3""""
            )
        )

    test("a filter before connectBy applies to both the seed and the step"):
        assertEquals(
            sql(QueryCompiler.compile(from[Node].filter(n => n.id > 0).connectBy((n, prior) => n.parentId === prior.id).startWith(n => n.parentId.isEmpty).map((n, l) => (n.name, l)))),
            lines(
                "WITH RECURSIVE",
                """"cte1"("c1", "c2", "c3", "c4") AS (""",
                "    (",
                "        SELECT",
                """            "t1"."id" AS "c1",""",
                """            "t1"."parent_id" AS "c2",""",
                """            "t1"."name" AS "c3",""",
                """            1 AS "c4"""",
                "        FROM",
                """            "node" AS "t1"""",
                "        WHERE",
                """            "t1"."id" > 0 AND "t1"."parent_id" IS NULL""",
                "    )",
                "    UNION ALL",
                "    (",
                "        SELECT",
                """            "t1"."id" AS "c1",""",
                """            "t1"."parent_id" AS "c2",""",
                """            "t1"."name" AS "c3",""",
                """            "t2"."c4" + 1 AS "c4"""",
                "        FROM",
                """            "node" AS "t1"""",
                """            INNER JOIN "cte1" AS "t2" ON "t1"."parent_id" = "t2"."c1"""",
                "        WHERE",
                """            "t1"."id" > 0""",
                "    )",
                ")",
                "SELECT",
                """    "t3"."c3" AS "c1",""",
                """    "t3"."c4" AS "c2"""",
                "FROM",
                """    "cte1" AS "t3""""
            )
        )

    test("connectBy accepts a single subquery source"):
        assertEquals(
            sql(QueryCompiler.compile(from(from[Node].filter(n => n.id > 0).map(n => (id = n.id, parentId = n.parentId, name = n.name))).connectBy((n, prior) => n.parentId === prior.id).startWith(n => n.parentId.isEmpty).map((n, l) => (n.name, l)))),
            lines(
                "WITH RECURSIVE",
                """"cte1"("c1", "c2", "c3", "c4") AS (""",
                "    (",
                "        SELECT",
                """            "t2"."c1" AS "c1",""",
                """            "t2"."c2" AS "c2",""",
                """            "t2"."c3" AS "c3",""",
                """            1 AS "c4"""",
                "        FROM",
                "            (",
                "                SELECT",
                """                    "t1"."id" AS "c1",""",
                """                    "t1"."parent_id" AS "c2",""",
                """                    "t1"."name" AS "c3"""",
                "                FROM",
                """                    "node" AS "t1"""",
                "                WHERE",
                """                    "t1"."id" > 0""",
                """            ) AS "t2"""",
                "        WHERE",
                """            "t2"."c2" IS NULL""",
                "    )",
                "    UNION ALL",
                "    (",
                "        SELECT",
                """            "t2"."c1" AS "c1",""",
                """            "t2"."c2" AS "c2",""",
                """            "t2"."c3" AS "c3",""",
                """            "t3"."c4" + 1 AS "c4"""",
                "        FROM",
                "            (",
                "                SELECT",
                """                    "t1"."id" AS "c1",""",
                """                    "t1"."parent_id" AS "c2",""",
                """                    "t1"."name" AS "c3"""",
                "                FROM",
                """                    "node" AS "t1"""",
                "                WHERE",
                """                    "t1"."id" > 0""",
                """            ) AS "t2"""",
                """            INNER JOIN "cte1" AS "t3" ON "t2"."c2" = "t3"."c1"""",
                "    )",
                ")",
                "SELECT",
                """    "t4"."c3" AS "c1",""",
                """    "t4"."c4" AS "c2"""",
                "FROM",
                """    "cte1" AS "t4""""
            )
        )

    test("connectBy rejects a join source"):
        assert(
            compileErrors("QueryCompiler.compile(from[Node].join[Post].on((n, p) => n.id === p.userId).connectBy((n, prior) => n._1.parentId === prior._1.id))")
                .contains("Recursive queries must start from a single table or subquery")
        )

    test("connectBy rejects a multi-table source"):
        assert(
            compileErrors("QueryCompiler.compile(from[Node].crossJoin[Post].connectBy((n, prior) => n._1.parentId === prior._1.parentId))")
                .contains("Recursive queries must start from a single table or subquery")
        )