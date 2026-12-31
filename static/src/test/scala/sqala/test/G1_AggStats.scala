package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.test.StaticFixture.*

/**
 * Aggregates: the basic family (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`,
 * `ANY_VALUE`), statistical aggregates, the regression family,
 * ordered-set aggregates, and the `GROUP_CONCAT` alias of `listAgg`.
 */
class G1_AggStats extends munit.FunSuite:
    test("variance and covariance aggregates print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => (a = stddevSamp(w.id), b = varPop(w.id), c = covarSamp(w.id, w.score))))),
            lines(
                "SELECT",
                """    STDDEV_SAMP("t1"."id") AS "c1",""",
                """    VAR_POP("t1"."id") AS "c2",""",
                """    COVAR_SAMP("t1"."id", "t1"."score") AS "c3"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )

    test("the regression family prints the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => (
                a = regrIntercept(w.id, w.score),
                b = regrCount(w.id, w.score),
                c = regrR2(w.id, w.score),
                d = regrAvgx(w.id, w.score),
                e = regrAvgy(w.id, w.score),
                f = regrSxx(w.id, w.score),
                g = regrSyy(w.id, w.score),
                h = regrSxy(w.id, w.score)
            )))),
            lines(
                "SELECT",
                """    REGR_INTERCEPT("t1"."id", "t1"."score") AS "c1",""",
                """    REGR_COUNT("t1"."id", "t1"."score") AS "c2",""",
                """    REGR_R2("t1"."id", "t1"."score") AS "c3",""",
                """    REGR_AVGX("t1"."id", "t1"."score") AS "c4",""",
                """    REGR_AVGY("t1"."id", "t1"."score") AS "c5",""",
                """    REGR_SXX("t1"."id", "t1"."score") AS "c6",""",
                """    REGR_SYY("t1"."id", "t1"."score") AS "c7",""",
                """    REGR_SXY("t1"."id", "t1"."score") AS "c8"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )

    test("groupConcat is an alias of listAgg"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => groupConcat(w.name, ",", w.id.asc)))),
            lines(
                "SELECT",
                """    STRING_AGG("t1"."name", ',' ORDER BY "t1"."id" ASC) AS "c1"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => groupConcat(w.name, ",", w.id.asc)))),
            sql(QueryCompiler.compile(from[Wide].map(w => listAgg(w.name, ",", w.id.asc))))
        )

    test("basic aggregates print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => (a = count(), b = count(w.id), c = countDistinct(w.id), d = sum(w.id), e = avg(w.id), f = min(w.id), g = max(w.id), h = anyValue(w.name))))),
            lines(
                "SELECT",
                """    COUNT(*) AS "c1",""",
                """    COUNT("t1"."id") AS "c2",""",
                """    COUNT(DISTINCT "t1"."id") AS "c3",""",
                """    SUM("t1"."id") AS "c4",""",
                """    AVG("t1"."id") AS "c5",""",
                """    MIN("t1"."id") AS "c6",""",
                """    MAX("t1"."id") AS "c7",""",
                """    ANY_VALUE("t1"."name") AS "c8"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )

    test("population variance and correlation print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => (a = stddevPop(w.id), b = varSamp(w.id), c = covarPop(w.id, w.score), d = corr(w.id, w.score), e = regrSlope(w.id, w.score))))),
            lines(
                "SELECT",
                """    STDDEV_POP("t1"."id") AS "c1",""",
                """    VAR_SAMP("t1"."id") AS "c2",""",
                """    COVAR_POP("t1"."id", "t1"."score") AS "c3",""",
                """    CORR("t1"."id", "t1"."score") AS "c4",""",
                """    REGR_SLOPE("t1"."id", "t1"."score") AS "c5"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )

    test("ordered-set aggregates print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => (a = percentileCont(0.5, w.id.desc), b = percentileDisc(0.5, w.id.desc))))),
            lines(
                "SELECT",
                """    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY "t1"."id" DESC) AS "c1",""",
                """    PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY "t1"."id" DESC) AS "c2"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )

    test("listAgg and stringAgg print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Wide].map(w => (a = listAgg(w.name, ",", w.id.asc), b = stringAgg(w.name, ",", w.id.asc))))),
            lines(
                "SELECT",
                """    STRING_AGG("t1"."name", ',' ORDER BY "t1"."id" ASC) AS "c1",""",
                """    STRING_AGG("t1"."name", ',' ORDER BY "t1"."id" ASC) AS "c2"""",
                "FROM",
                """    "wide" AS "t1""""
            )
        )

    test("statistical aggregates yield an optional decimal"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (stddevSamp(w.id): Option[BigDecimal])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (varPop(w.id): Option[BigDecimal])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (covarSamp(w.id, w.score): Option[BigDecimal])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (regrIntercept(w.id, w.score): Option[BigDecimal])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (regrR2(w.id, w.score): Option[BigDecimal])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (regrAvgx(w.id, w.score): Option[BigDecimal])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (regrAvgy(w.id, w.score): Option[BigDecimal])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (regrSxx(w.id, w.score): Option[BigDecimal])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (regrSyy(w.id, w.score): Option[BigDecimal])))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (regrSxy(w.id, w.score): Option[BigDecimal])))"), "")

    test("regrCount yields a non-optional long"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (regrCount(w.id, w.score): Long)))"), "")

    test("groupConcat yields an optional string"):
        assertEquals(compileErrors("""QueryCompiler.compile(from[Wide].map(w => (groupConcat(w.name, ",", w.id.asc): Option[String])))"""), "")

    test("statistical aggregates accept numeric operand forms"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => stddevSamp(1)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => stddevSamp(w.id)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => stddevSamp(w.score)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => stddevSamp(w.id + 1)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => covarSamp(w.id, w.id + 1)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => regrSlope(from[Wide].map(x => max(x.id)).asExpr, w.score)))"), "")

    test("statistical aggregates reject a non-numeric operand"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => stddevSamp(w.name)))")),
            List("Type String cannot be converted to SQL numeric.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => varPop(w.birth)))")),
            List("Type java.time.LocalDate cannot be converted to SQL numeric.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => covarSamp(w.name, w.id)))")),
            List("Type String cannot be converted to SQL numeric.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => covarSamp(w.id, w.name)))")),
            List("Type String cannot be converted to SQL numeric.")
        )

    test("the regression family checks both argument positions"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => regrIntercept(w.name, w.id)))")),
            List("Type String cannot be converted to SQL numeric.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => regrCount(w.id, w.name)))")),
            List("Type String cannot be converted to SQL numeric.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => regrR2(w.flag, w.id)))")),
            List("Type Boolean cannot be converted to SQL numeric.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => regrAvgx(w.id, w.flag)))")),
            List("Type Boolean cannot be converted to SQL numeric.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => regrAvgy(w.name, w.id)))")),
            List("Type String cannot be converted to SQL numeric.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => regrSxx(w.id, w.name)))")),
            List("Type String cannot be converted to SQL numeric.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => regrSyy(w.name, w.id)))")),
            List("Type String cannot be converted to SQL numeric.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(w => regrSxy(w.id, w.name)))")),
            List("Type String cannot be converted to SQL numeric.")
        )

    test("groupConcat rejects non-string arguments"):
        assertEquals(
            messages(compileErrors("""QueryCompiler.compile(from[Wide].map(w => groupConcat(w.id, ",", w.id.asc)))""")),
            List("Type Int cannot be converted to SQL string.")
        )
        assert(compileErrors("""QueryCompiler.compile(from[Wide].map(w => groupConcat(w.name, 1, w.id.asc)))""").nonEmpty)

    test("statistical aggregates work as window functions and in having"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => stddevSamp(w.id).over(partitionBy(w.id))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].groupBy(w => w.id).having(w => varPop(w.id) > 1).map(w => count()))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => regrCount(w.id, w.score).filter(w.id > 0)))"), "")