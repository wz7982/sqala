package sqala.test

import StaticFixture.*
import sqala.dialect.PostgresqlDialect
import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*
import sqala.static.dsl.table.*

import scala.compiletime.testing.typeCheckErrors

class R3_MatchRecognize extends munit.FunSuite:
    case class Event(id: Int, accountId: Int, amount: Long, kind: String, ts: Long)
    case class MeasureDto(start: Long, total: Option[BigDecimal])
    case class MeasureUser(id: Int, name: String)

    test("matchRecognize compiles a basic query"):
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    tableRef[Event].matchRecognize(s =>
                        s.partitionBy(e => e.accountId)
                            .sortBy(e => e.ts)
                            .oneRowPerMatch
                            .define(d => (
                                start = true,
                                down = d.down.amount < prev(d.down.amount),
                                up = d.up.amount > prev(d.up.amount)
                            ))
                            .pattern(p => p.start ~ p.down.+ ~ p.up.+)
                            .measures(d => (
                                startTime = d.start.ts,
                                endTime = finalized(last(d.up.ts)),
                                matchNum = matchNumber(),
                                matchVar = classifier()
                            ))
                    )
                ).map(r => r)
            )),
            lines(
                "SELECT",
                """    "t2"."c1" AS "c1",""",
                """    "t2"."c2" AS "c2",""",
                """    "t2"."c3" AS "c3",""",
                """    "t2"."c4" AS "c4"""",
                "FROM",
                """    "event" AS "t1"""",
                "    MATCH_RECOGNIZE(",
                "        PARTITION BY",
                """            "account_id"""",
                "        ORDER BY",
                """            "ts" ASC""",
                "        MEASURES",
                """            "start"."ts" AS "c1",""",
                """            FINAL LAST("up"."ts") AS "c2",""",
                """            MATCH_NUMBER() AS "c3",""",
                """            CLASSIFIER() AS "c4"""",
                "        ONE ROW PER MATCH",
                """        PATTERN ("start" "down"+ "up"+)""",
                "        DEFINE",
                """            "start" AS TRUE,""",
                """            "down" AS "down"."amount" < PREV("down"."amount"),""",
                """            "up" AS "up"."amount" > PREV("up"."amount")""",
                """    ) AS "t2""""
            )
        )

    test("all rows, skip mode and navigation functions"):
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    tableRef[Event].matchRecognize(s =>
                        s.sortBy(e => e.ts.desc)
                            .allRowsPerMatch
                            .define(d => (
                                a = true,
                                b = d.b.amount > prev(d.b.amount)
                            ))
                            .afterMatchSkipToNextRow
                            .pattern(p => p.a ~ p.b.+)
                            .measures(d => (
                                total = running(sum(d.b.amount)),
                                f = first(d.a.amount),
                                f2 = first(d.a.amount, 2),
                                l2 = last(d.b.amount, 2),
                                p2 = prev(d.b.amount, 2),
                                n2 = next(d.b.amount, 2)
                            ))
                    )
                ).map(r => r)
            )),
            lines(
                "SELECT",
                """    "t2"."c1" AS "c1",""",
                """    "t2"."c2" AS "c2",""",
                """    "t2"."c3" AS "c3",""",
                """    "t2"."c4" AS "c4",""",
                """    "t2"."c5" AS "c5",""",
                """    "t2"."c6" AS "c6"""",
                "FROM",
                """    "event" AS "t1"""",
                "    MATCH_RECOGNIZE(",
                "        ORDER BY",
                """            "ts" DESC""",
                "        MEASURES",
                """            RUNNING SUM("b"."amount") AS "c1",""",
                """            FIRST("a"."amount") AS "c2",""",
                """            FIRST("a"."amount", 2) AS "c3",""",
                """            LAST("b"."amount", 2) AS "c4",""",
                """            PREV("b"."amount", 2) AS "c5",""",
                """            NEXT("b"."amount", 2) AS "c6"""",
                "        ALL ROWS PER MATCH",
                "        AFTER MATCH SKIP TO NEXT ROW",
                """        PATTERN ("a" "b"+)""",
                "        DEFINE",
                """            "a" AS TRUE,""",
                """            "b" AS "b"."amount" > PREV("b"."amount")""",
                """    ) AS "t2""""
            )
        )

    test("pattern quantifiers"):
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    tableRef[Event].matchRecognize(s =>
                        s.sortBy(e => e.ts)
                            .define(d => (
                                a = true,
                                b = true,
                                c = true,
                                d = true,
                                e = true,
                                f = true
                            ))
                            .pattern(p =>
                                p.a.? ~ p.b.* ~ p.c.between(1, 10) ~ p.d.least(3) ~ p.e.most(10) ~ p.f.at(3)
                            )
                            .measures(d => (m = d.a.id))
                    )
                ).map(r => r)
            )),
            lines(
                "SELECT",
                """    "t2"."c1" AS "c1"""",
                "FROM",
                """    "event" AS "t1"""",
                "    MATCH_RECOGNIZE(",
                "        ORDER BY",
                """            "ts" ASC""",
                "        MEASURES",
                """            "a"."id" AS "c1"""",
                """        PATTERN ("a"? "b"* "c"{1,10} "d"{3,} "e"{,10} "f"{3})""",
                "        DEFINE",
                """            "a" AS TRUE,""",
                """            "b" AS TRUE,""",
                """            "c" AS TRUE,""",
                """            "d" AS TRUE,""",
                """            "e" AS TRUE,""",
                """            "f" AS TRUE""",
                """    ) AS "t2""""
            )
        )

    test("pattern permute, exclusion and anchors"):
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    tableRef[Event].matchRecognize(s =>
                        s.sortBy(e => e.ts)
                            .define(d => (a = true, b = true))
                            .pattern(p => ^ ~ permute(p.a, p.b) ~ exclusion(p.a) ~ $)
                            .measures(d => (m = d.a.id))
                    )
                ).map(r => r)
            )),
            lines(
                "SELECT",
                """    "t2"."c1" AS "c1"""",
                "FROM",
                """    "event" AS "t1"""",
                "    MATCH_RECOGNIZE(",
                "        ORDER BY",
                """            "ts" ASC""",
                "        MEASURES",
                """            "a"."id" AS "c1"""",
                """        PATTERN (^ PERMUTE("a", "b") {-"a"-} $)""",
                "        DEFINE",
                """            "a" AS TRUE,""",
                """            "b" AS TRUE""",
                """    ) AS "t2""""
            )
        )

    test("pattern alternation and multiple partition and sort keys"):
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    tableRef[Event].matchRecognize(s =>
                        s.partitionBy(e => (e.accountId, e.kind))
                            .sortBy(e => (e.ts, e.id.desc))
                            .define(d => (a = true, b = true))
                            .pattern(p => p.a | p.b)
                            .measures(d => (m = d.a.id))
                    )
                ).map(r => r)
            )),
            lines(
                "SELECT",
                """    "t2"."c1" AS "c1"""",
                "FROM",
                """    "event" AS "t1"""",
                "    MATCH_RECOGNIZE(",
                "        PARTITION BY",
                """            "account_id",""",
                """            "kind"""",
                "        ORDER BY",
                """            "ts" ASC,""",
                """            "id" DESC""",
                "        MEASURES",
                """            "a"."id" AS "c1"""",
                """        PATTERN ("a" | "b")""",
                "        DEFINE",
                """            "a" AS TRUE,""",
                """            "b" AS TRUE""",
                """    ) AS "t2""""
            )
        )

    test("after match skip modes"):
        assert(
            sql(QueryCompiler.compile(
                from(
                    tableRef[Event].matchRecognize(s =>
                        s.sortBy(e => e.ts)
                            .define(d => (a = true, b = true))
                            .afterMatchSkipPastLastRow
                            .pattern(p => p.a ~ p.b)
                            .measures(d => (m = d.a.id))
                    )
                ).map(r => r)
            )).contains("AFTER MATCH SKIP PAST LAST ROW")
        )
        assert(
            sql(QueryCompiler.compile(
                from(
                    tableRef[Event].matchRecognize(s =>
                        s.sortBy(e => e.ts)
                            .define(d => (a = true, b = true))
                            .afterMatchSkipToFirst(p => p.b)
                            .pattern(p => p.a ~ p.b)
                            .measures(d => (m = d.a.id))
                    )
                ).map(r => r)
            )).contains("""AFTER MATCH SKIP TO FIRST "b"""")
        )
        assert(
            sql(QueryCompiler.compile(
                from(
                    tableRef[Event].matchRecognize(s =>
                        s.sortBy(e => e.ts)
                            .define(d => (a = true, b = true))
                            .afterMatchSkipToLast(p => p.b)
                            .pattern(p => p.a ~ p.b)
                            .measures(d => (m = d.a.id))
                    )
                ).map(r => r)
            )).contains("""AFTER MATCH SKIP TO LAST "b"""")
        )
        assert(
            sql(QueryCompiler.compile(
                from(
                    tableRef[Event].matchRecognize(s =>
                        s.sortBy(e => e.ts)
                            .define(d => (a = true, b = true))
                            .afterMatchSkipTo(p => p.b)
                            .pattern(p => p.a ~ p.b)
                            .measures(d => (m = d.a.id))
                    )
                ).map(r => r)
            )).contains("""AFTER MATCH SKIP TO "b"""")
        )

    test("matchRecognize accepts a subquery source"):
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    from[Event]
                        .map(e => (acc = e.accountId, amt = e.amount))
                        .matchRecognize(s =>
                            s.sortBy(e => e.acc)
                                .define(d => (a = true))
                                .pattern(p => p.a.+)
                                .measures(d => (m = d.a.amt))
                        )
                ).map(r => r)
            )),
            lines(
                "SELECT",
                """    "t3"."c1" AS "c1"""",
                "FROM",
                "    (",
                "        SELECT",
                """            "t1"."account_id" AS "c1",""",
                """            "t1"."amount" AS "c2"""",
                "        FROM",
                """            "event" AS "t1"""",
                """    ) AS "t2"""",
                "    MATCH_RECOGNIZE(",
                "        ORDER BY",
                """            "c1" ASC""",
                "        MEASURES",
                """            "a"."c2" AS "c1"""",
                """        PATTERN ("a"+)""",
                "        DEFINE",
                """            "a" AS TRUE""",
                """    ) AS "t3""""
            )
        )

    test("matchRecognize measures support native values and case classes"):
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    tableRef[Event].matchRecognize(s =>
                        s.define(d => (a = true))
                            .pattern(p => p.a)
                            .measures(d => d.a.id)
                    )
                ).map(r => r)
            )),
            lines(
                "SELECT",
                """    "t2"."c1" AS "c1"""",
                "FROM",
                """    "event" AS "t1"""",
                "    MATCH_RECOGNIZE(",
                "        MEASURES",
                """            "a"."id" AS "c1"""",
                """        PATTERN ("a")""",
                "        DEFINE",
                """            "a" AS TRUE""",
                """    ) AS "t2""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    tableRef[Event].matchRecognize(s =>
                        s.define(d => (a = true))
                            .pattern(p => p.a)
                            .measures(d => MeasureDto(d.a.ts, running(sum(d.a.amount))))
                    )
                ).map(r => (r.start, r.total))
            )),
            lines(
                "SELECT",
                """    "t2"."c1" AS "c1",""",
                """    "t2"."c2" AS "c2"""",
                "FROM",
                """    "event" AS "t1"""",
                "    MATCH_RECOGNIZE(",
                "        MEASURES",
                """            "a"."ts" AS "c1",""",
                """            RUNNING SUM("a"."amount") AS "c2"""",
                """        PATTERN ("a")""",
                "        DEFINE",
                """            "a" AS TRUE""",
                """    ) AS "t2""""
            )
        )

    test("matchRecognize navigation function result types"):
        val errors = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.table.*
import sqala.static.compiler.QueryCompiler
case class Event(id: Int, accountId: Int, amount: Long, kind: String, ts: Long)
def q = QueryCompiler.compile(
    from(
        tableRef[Event].matchRecognize(s =>
            s.define(d => (a = true))
                .pattern(p => p.a)
                .measures(d => (
                    m = classifier(),
                    n = matchNumber(),
                    f = first(d.a.amount),
                    l = last(d.a.amount, 2),
                    p = prev(d.a.amount),
                    nx = next(d.a.amount),
                    t = running(sum(d.a.amount)),
                    fin = finalized(last(d.a.amount))
                ))
        )
    ).map(r => (
        m = r.m: String,
        n = r.n: Int,
        f = r.f: Option[Long],
        l = r.l: Option[Long],
        p = r.p: Option[Long],
        nx = r.nx: Option[Long],
        t = r.t: Option[BigDecimal],
        fin = r.fin: Option[Long]
    ))
)
"""
        )
        assertEquals(errors.map(_.message), Nil)

    test("matchRecognize dynamic variable errors"):
        val undefinedDefine = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.table.*
import sqala.static.compiler.QueryCompiler
case class Event(id: Int, accountId: Int, amount: Long, kind: String, ts: Long)
def q = QueryCompiler.compile(
from(tableRef[Event].matchRecognize(s =>
    s.define(d => (start = d.missing.amount > 0))
        .pattern(p => p.start)
        .measures(d => (m = d.start.id))
)).map(r => r))
"""
        )
        assert(undefinedDefine.exists(_.message.contains("""Pattern variable "missing" is not defined in `define`""")), undefinedDefine.map(_.message))
        assert(undefinedDefine.exists(_.message.contains("near `d.missing`")), undefinedDefine.map(_.message))
        assert(undefinedDefine.forall(error => !error.message.contains("Method `")), undefinedDefine.map(_.message))

        val undefinedPattern = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.table.*
import sqala.static.compiler.QueryCompiler
case class Event(id: Int, accountId: Int, amount: Long, kind: String, ts: Long)
def q = QueryCompiler.compile(
from(tableRef[Event].matchRecognize(s =>
    s.define(d => (start = true))
        .pattern(p => p.start ~ p.missing)
        .measures(d => (m = d.start.id))
)).map(r => r))
"""
        )
        assert(undefinedPattern.exists(_.message.contains("""Pattern variable "missing" is not defined in `define`""")), undefinedPattern.map(_.message))

        val undefinedMeasure = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.table.*
import sqala.static.compiler.QueryCompiler
case class Event(id: Int, accountId: Int, amount: Long, kind: String, ts: Long)
def q = QueryCompiler.compile(
from(tableRef[Event].matchRecognize(s =>
    s.define(d => (start = true))
        .pattern(p => p.start)
        .measures(d => (m = d.missing.id))
)).map(r => r))
"""
        )
        assert(undefinedMeasure.exists(_.message.contains("""Pattern variable "missing" is not defined in `define`""")), undefinedMeasure.map(_.message))

        val undefinedSkip = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.table.*
import sqala.static.compiler.QueryCompiler
case class Event(id: Int, accountId: Int, amount: Long, kind: String, ts: Long)
def q = QueryCompiler.compile(
from(tableRef[Event].matchRecognize(s =>
    s.define(d => (start = true))
        .afterMatchSkipToLast(p => p.missing)
        .pattern(p => p.start)
        .measures(d => (m = d.start.id))
)).map(r => r))
"""
        )
        assert(undefinedSkip.exists(_.message.contains("""Pattern variable "missing" is not defined in `define`""")), undefinedSkip.map(_.message))

        val nonLiteral = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.table.*
import sqala.static.compiler.QueryCompiler
case class Event(id: Int, accountId: Int, amount: Long, kind: String, ts: Long)
def q(name: String) = QueryCompiler.compile(
from(tableRef[Event].matchRecognize(s =>
    s.define(d => (start = true))
        .pattern(p => p.start)
        .measures(d => (m = d.selectDynamic(name).id))
)).map(r => r))
"""
        )
        assert(nonLiteral.exists(_.message.contains("must be a string literal")), nonLiteral.map(_.message))

        val nonBooleanDefine = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.table.*
import sqala.static.compiler.QueryCompiler
case class Event(id: Int, accountId: Int, amount: Long, kind: String, ts: Long)
def q = QueryCompiler.compile(
from(tableRef[Event].matchRecognize(s =>
    s.define(d => (start = d.start.amount))
        .pattern(p => p.start)
        .measures(d => (m = d.start.id))
)).map(r => r))
"""
        )
        assert(nonBooleanDefine.exists(_.message.contains("Define conditions must be boolean expressions")), nonBooleanDefine.map(_.message))

        val nestedQuantifier = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.table.*
import sqala.static.compiler.QueryCompiler
case class Event(id: Int, accountId: Int, amount: Long, kind: String, ts: Long)
def q = QueryCompiler.compile(
from(tableRef[Event].matchRecognize(s =>
    s.define(d => (start = true))
        .pattern(p => p.start.+.+)
        .measures(d => (m = d.start.id))
)).map(r => r))
"""
        )
        assert(nestedQuantifier.exists(_.message.contains("Row pattern quantifiers cannot be nested")), nestedQuantifier.map(_.message))

    test("matchRecognize partitionBy and sortBy require source column references"):
        val partitionErrors = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.table.*
import sqala.static.compiler.QueryCompiler
case class Event(id: Int, accountId: Int, amount: Long, kind: String, ts: Long)
def q1 = QueryCompiler.compile(from(tableRef[Event].matchRecognize(s =>
    s.partitionBy(_ => 1)
        .define(d => (a = true))
        .pattern(p => p.a)
        .measures(d => (m = d.a.id))
)).map(r => r))
def q2 = QueryCompiler.compile(from(tableRef[Event].matchRecognize(s =>
    s.partitionBy(e => e.amount + 1)
        .define(d => (a = true))
        .pattern(p => p.a)
        .measures(d => (m = d.a.id))
)).map(r => r))
"""
        )
        assertEquals(partitionErrors.size, 2, partitionErrors.map(_.message).mkString("\n---\n"))
        partitionErrors.foreach: error =>
            assert(
                error.message.contains("Only source table column references are allowed in matchRecognize partitionBy"),
                error.message
            )

        val sortErrors = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.table.*
import sqala.static.compiler.QueryCompiler
case class Event(id: Int, accountId: Int, amount: Long, kind: String, ts: Long)
def q1 = QueryCompiler.compile(from(tableRef[Event].matchRecognize(s =>
    s.sortBy(_ => 1)
        .define(d => (a = true))
        .pattern(p => p.a)
        .measures(d => (m = d.a.id))
)).map(r => r))
def q2 = QueryCompiler.compile(from(tableRef[Event].matchRecognize(s =>
    s.sortBy(e => e.amount + 1)
        .define(d => (a = true))
        .pattern(p => p.a)
        .measures(d => (m = d.a.id))
)).map(r => r))
"""
        )
        assertEquals(sortErrors.size, 2, sortErrors.map(_.message).mkString("\n---\n"))
        sortErrors.foreach: error =>
            assert(
                error.message.contains("Only source table column references are allowed in matchRecognize sortBy"),
                error.message
            )

    test("matchRecognize navigation functions require the proper context"):
        val errors = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.table.*
import sqala.static.compiler.QueryCompiler
case class Event(id: Int, accountId: Int, amount: Long, kind: String, ts: Long)
def q1 = QueryCompiler.compile(from[Event].map(e => prev(e.amount)))
def q2 = QueryCompiler.compile(from[Event].map(e => finalized(e.amount)))
def q3 = QueryCompiler.compile(
    from(tableRef[Event].matchRecognize(s =>
        s.define(d => (a = classifier()))
            .pattern(p => p.a)
            .measures(d => (m = d.a.id))
    ))
)
"""
        )
        assert(errors.exists(_.message.contains("can only be used in matchRecognize define or measures")), errors.map(_.message))
        assert(errors.exists(_.message.contains("can only be used in matchRecognize measures")), errors.map(_.message))