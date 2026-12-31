package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.test.StaticFixture.{lines, sql}

/**
 * Comparison operators across every operand form: literals, optional
 * literals, columns, computed expressions, aggregates, windows, scalar
 * subqueries, quantified subqueries and tuples.
 */
class A4_CompareMatrix extends munit.FunSuite:
    test("comparison operators print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => (a = w.id === 1, b = w.id <> 1, c = w.id > 1, d = w.id >= 1, e = w.id < 1, f = w.id <= 1)))),
            lines(
                "SELECT",
                """    "t1"."id" = 1 AS "c1",""",
                """    "t1"."id" <> 1 AS "c2",""",
                """    "t1"."id" > 1 AS "c3",""",
                """    "t1"."id" >= 1 AS "c4",""",
                """    "t1"."id" < 1 AS "c5",""",
                """    "t1"."id" <= 1 AS "c6"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )

    test("== and != print standard and null-safe sql"):
        assertEquals(
            sql(
                QueryCompiler.compile(
                    from[Wide].map(w =>
                        (
                            a = w.id == 1,
                            b = w.id != 1,
                            c = w.score == 1L,
                            d = w.score != 1L
                        )
                    )
                )
            ),
            lines(
                "SELECT",
                """    "t1"."id" = 1 AS "c1",""",
                """    "t1"."id" <> 1 AS "c2",""",
                """    "t1"."score" IS NOT DISTINCT FROM 1 AS "c3",""",
                """    "t1"."score" IS DISTINCT FROM 1 AS "c4"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )

    test("== and != accept comparison operand forms"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id == 1))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id != 1L))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.score == Option(1L)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name != \"x\"))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.birth == \"2026-01-01\"))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id == (from[Wide].map(x => max(x.id)).asExpr: Option[Int])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id != any(from[Wide].map(x => x.id))))"), "")

    test("equality accepts every numeric operand form"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === 1))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === 1L))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === 1.0))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === Option(1)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === w.id))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === w.score))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.score === w.id))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === w.id + 1))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === from[Wide].map(x => max(x.id)).asExpr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === any(from[Wide].map(x => x.id))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === all(from[Wide].map(x => x.id))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => 1 === w.id))"), "")

    test("equality rejects mismatched types in every operand form"):
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === \"x\"))").contains("Cannot compare types Int and String"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === true))").contains("Cannot compare types Int and Boolean"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === Option(\"x\")))").contains("Cannot compare types Int and Option[String]"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === w.name))").contains("Cannot compare types Int and String"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === w.flag))").contains("Cannot compare types Int and Boolean"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === w.birth))").contains("Cannot compare types Int and java.time.LocalDate"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === w.name ++ \"x\"))").contains("Cannot compare types Int and String"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === upper(w.name)))").contains("Cannot compare types Int and String"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === from[Wide].map(x => max(x.name)).asExpr))").contains("Cannot compare types Int and Option[String]"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === any(from[Wide].map(x => x.name))))").contains("Cannot compare types Int and String"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id === all(from[Wide].map(x => x.name))))").contains("Cannot compare types Int and String"))

    test("inequality follows the same rules as equality"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id <> 1L))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id <> w.score))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id <> from[Wide].map(x => max(x.id)).asExpr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id <> any(from[Wide].map(x => x.id))))"), "")
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id <> w.name))").contains("Cannot compare types Int and String"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id <> any(from[Wide].map(x => x.name))))").contains("Cannot compare types Int and String"))

    test("ordering operators accept numeric operand forms"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id > 1))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id >= 1L))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id < w.score))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id <= w.id + 1))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id > from[Wide].map(x => max(x.id)).asExpr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id > any(from[Wide].map(x => x.id))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id > all(from[Wide].map(x => x.id))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => 1 < w.id))"), "")

    test("ordering operators reject mismatched types in every operand form"):
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id > \"x\"))").contains("Cannot compare types Int and String"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id >= w.name))").contains("Cannot compare types Int and String"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id < w.flag))").contains("Cannot compare types Int and Boolean"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id <= w.birth))").contains("Cannot compare types Int and java.time.LocalDate"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id > from[Wide].map(x => max(x.name)).asExpr))").contains("Cannot compare types Int and Option[String]"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id > any(from[Wide].map(x => x.name))))").contains("Cannot compare types Int and String"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id > all(from[Wide].map(x => x.name))))").contains("Cannot compare types Int and String"))

    test("aggregates and windows compare within a grouped projection"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].groupBy(w => w.id).map(w => (w.id) === sum(w.id)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].groupBy(w => w.id).map(w => (w.id) > count()))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].groupBy(w => w.id).map(w => (w.id) <= count().over()))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].groupBy(w => w.id).map(w => sum(w.id) === count()))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => count() === 1))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => count().over() === 1L))"), "")
        assert(compileErrors("QueryCompiler.compile(from[Wide].groupBy(w => w.id).map(w => (w.id) === max(w.name)))").contains("Cannot compare types Int and Option[String]"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => count() === \"x\"))").contains("Cannot compare types Long and String"))

    test("a plain column cannot be compared with an aggregate in the same projection"):
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id > sum(w.id)))").contains("must appear in `groupBy` or be used in an aggregate function"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => count() === w.id))").contains("must appear in `groupBy` or be used in an aggregate function"))

    test("strings compare with strings and with temporal values"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name === \"x\"))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name > \"x\"))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name === upper(w.name)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name === any(from[Wide].map(x => x.name))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.birth === \"2026-01-01\"))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.birth > w.birth))"), "")
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name === 1))").contains("Cannot compare types String and Int"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.birth === 1))").contains("Cannot compare types java.time.LocalDate and Int"))

    test("booleans compare only with booleans"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.flag === true))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.flag === w.flag))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.flag === (w.id > 1)))"), "")
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.flag === 1))").contains("Cannot compare types Boolean and Int"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.flag === \"x\"))").contains("Cannot compare types Boolean and String"))

    test("optional operands are accepted on both sides"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.score === 1L))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.score === Option(1L)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.score === w.id))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.score === w.score))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.score > any(from[Wide].map(x => x.id))))"), "")
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.score === w.name))").contains("Cannot compare types Option[Long] and String"))

    test("a null test requires an optional column"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.score.isEmpty))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.score.isDefined))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => !w.score.isEmpty))"), "")
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.id.isEmpty))").nonEmpty)
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => w.name.isEmpty))").nonEmpty)

    test("tuples compare element by element"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (w.id, w.name) === (1, \"x\")))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (w.id, w.name) === (w.id, w.name)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (w.id, w.score) === (1L, 2L)))"), "")
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => (w.id, w.name) === (1, 2)))").contains("Cannot compare types String and Int"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => (w.id, w.name) === (\"x\", \"y\")))").contains("Cannot compare types Int and String"))