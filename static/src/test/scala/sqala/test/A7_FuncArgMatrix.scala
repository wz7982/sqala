package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.test.StaticFixture.{lines, sql}

/**
 * Function arguments across operand forms: literals, columns, optional
 * columns, computed expressions and scalar subqueries. Each argument
 * position is checked against its own type requirement.
 */
class A7_FuncArgMatrix extends munit.FunSuite:
    test("functions print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => (a = upper(w.name), b = charLength(w.name), c = position("x", w.name), d = substring(w.name, 1, 2), e = abs(w.id), f = mod(w.id, 2), g = power(w.id, 2L), h = round(w.id, 1))))),
            lines(
                "SELECT",
                """    UPPER("t1"."name") AS "c1",""",
                """    CHAR_LENGTH("t1"."name") AS "c2",""",
                """    POSITION('x' IN "t1"."name") AS "c3",""",
                """    SUBSTRING("t1"."name" FROM 1 FOR 2) AS "c4",""",
                """    ABS("t1"."id") AS "c5",""",
                """    MOD("t1"."id", 2) AS "c6",""",
                """    POWER("t1"."id", 2) AS "c7",""",
                """    ROUND("t1"."id", 1) AS "c8"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )

    test("numeric aggregates accept numeric operand forms"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => sum(1)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => sum(w.id)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => sum(w.score)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => sum(w.id + 1)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => sum(Option(1))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => sum(from[Wide].map(x => max(x.id)).asExpr)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => sum(from[Wide].map(x => x.id).take(1).asExpr)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => avg(w.score)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => stddevPop(w.id)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => varSamp(w.score)))"), "")

    test("numeric aggregates reject non-numeric arguments"):
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => sum(w.name)))").contains("Type String cannot be converted to SQL numeric"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => sum(\"x\")))").contains("Type String cannot be converted to SQL numeric"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => avg(w.flag)))").contains("Type Boolean cannot be converted to SQL numeric"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => avg(w.birth)))").contains("Type java.time.LocalDate cannot be converted to SQL numeric"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => sum(from[Wide].map(x => max(x.name)).asExpr)))").contains("Type Option[String] cannot be converted to SQL numeric"))

    test("count and max accept any scalar argument"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => count(w.name)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => count(w.birth)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => countDistinct(w.name)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => max(w.birth)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => min(w.name)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => anyValue(w.flag)))"), "")

    test("two-argument statistical aggregates check both arguments"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => corr(w.id, w.score)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => covarPop(w.id, w.id + 1)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => regrSlope(w.id, w.score)))"), "")
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => corr(w.id, w.name)))").contains("Type String cannot be converted to SQL numeric"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => corr(w.name, w.id)))").contains("Type String cannot be converted to SQL numeric"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => covarPop(w.id, w.birth)))").contains("Type java.time.LocalDate cannot be converted to SQL numeric"))

    test("ordered-set aggregates check the fraction and the sort key"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => percentileCont(0.5, w.id.asc)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => percentileDisc(0.5, w.score.desc)))"), "")
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => percentileCont(\"x\", w.id.asc)))").contains("Type String cannot be converted to SQL numeric"))

    test("string aggregates check the value and the separator"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => listAgg(w.name, \",\", w.id.asc)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => stringAgg(w.name, \",\", w.id.asc)))"), "")
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => listAgg(w.id, \",\", w.id.asc)))").contains("Type Int cannot be converted to SQL string"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => listAgg(w.name, 1, w.id.asc)))").contains("Type Int cannot be converted to SQL string"))

    test("string functions accept string operand forms"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => upper(\"x\")))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => upper(w.name)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => lower(upper(w.name))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => charLength(w.name)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => upper(from[Wide].map(x => x.name).take(1).asExpr)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => position(w.name, \"x\")))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => btrim(w.name)))"), "")

    test("string functions reject non-string arguments in every position"):
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => upper(1)))").contains("Type Int cannot be converted to SQL string"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => upper(w.birth)))").contains("Type java.time.LocalDate cannot be converted to SQL string"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => charLength(w.id)))").contains("Type Int cannot be converted to SQL string"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => position(w.name, 1)))").contains("Type Int cannot be converted to SQL string"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => position(1, w.name)))").contains("Type Int cannot be converted to SQL string"))

    test("multi-argument string functions check each position"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => substring(w.name, 1)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => substring(w.name, 1, 2)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => lpad(w.name, 2)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => lpad(w.name, 2, \"0\")))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => overlay(w.name, \"x\", 1)))"), "")
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => substring(w.id, 1)))").contains("Type Int cannot be converted to SQL string"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => substring(w.name, \"x\")))").contains("Type String cannot be converted to SQL numeric"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => lpad(w.name, \"x\")))").contains("Type String cannot be converted to SQL numeric"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => lpad(w.name, 2, 3)))").contains("Type Int cannot be converted to SQL string"))

    test("numeric functions reject non-numeric arguments in every position"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => abs(w.score)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => mod(w.id, 2)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => power(w.id, 2L)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => round(w.id, 1)))"), "")
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => abs(w.name)))").contains("Type String cannot be converted to SQL numeric"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => sqrt(w.flag)))").contains("Type Boolean cannot be converted to SQL numeric"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => mod(w.id, w.name)))").contains("Type String cannot be converted to SQL numeric"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => power(w.name, w.id)))").contains("Type String cannot be converted to SQL numeric"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => round(w.id, \"x\")))").contains("Type String cannot be converted to SQL numeric"))

    test("a quantified subquery is not a function argument"):
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => sum(any(from[Wide].map(x => x.id)))))").nonEmpty)
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => upper(any(from[Wide].map(x => x.name)))))").nonEmpty)
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => abs(all(from[Wide].map(x => x.id)))))").nonEmpty)

    test("a multi-row subquery is not a function argument"):
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => sum(from[Wide].map(x => x.id).asExpr)))").contains("More than one row returned by a subquery used as an expression"))
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => upper(from[Wide].map(x => x.name).asExpr)))").contains("More than one row returned by a subquery used as an expression"))