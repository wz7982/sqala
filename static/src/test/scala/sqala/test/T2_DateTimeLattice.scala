package sqala.test

import sqala.metadata.Interval
import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.test.StaticFixture.{expect, lines, sql}

import java.time.{LocalDate, LocalDateTime, LocalTime, OffsetDateTime, OffsetTime}

/**
 * The date and time result lattice. Adding or subtracting an interval
 * keeps the operand's own datetime level: a date stays a local date, a
 * local date-time stays local, a time stays at its original offset level.
 * Subtracting two dates or two times yields an interval. An optional
 * operand makes the result optional.
 */
class T2_DateTimeLattice extends munit.FunSuite:
    test("adding an interval keeps the operand datetime level"):
        QueryCompiler.compile(from[Times].map(t => (t.dt + StaticFixture.interval: LocalDate)))
        QueryCompiler.compile(from[Times].map(t => (t.ts + StaticFixture.interval: OffsetDateTime)))
        QueryCompiler.compile(from[Times].map(t => (t.lts + StaticFixture.interval: LocalDateTime)))
        QueryCompiler.compile(from[Times].map(t => (t.tm + StaticFixture.interval: OffsetTime)))
        QueryCompiler.compile(from[Times].map(t => (t.ltm + StaticFixture.interval: LocalTime)))

    test("an optional operand makes the result optional"):
        QueryCompiler.compile(from[Times].map(t => (t.odt + StaticFixture.interval: Option[LocalDate])))
        QueryCompiler.compile(from[Times].map(t => (t.ots + StaticFixture.interval: Option[OffsetDateTime])))
        QueryCompiler.compile(from[Times].map(t => (t.otm + StaticFixture.interval: Option[OffsetTime])))
        QueryCompiler.compile(from[Times].map(t => (t.dt + t.oiv: Option[LocalDate])))
        QueryCompiler.compile(from[Times].map(t => (t.lts + t.oiv: Option[LocalDateTime])))

    test("subtracting an interval keeps the operand datetime level"):
        QueryCompiler.compile(from[Times].map(t => (t.dt - StaticFixture.interval: LocalDate)))
        QueryCompiler.compile(from[Times].map(t => (t.ts - StaticFixture.interval: OffsetDateTime)))
        QueryCompiler.compile(from[Times].map(t => (t.tm - StaticFixture.interval: OffsetTime)))
        QueryCompiler.compile(from[Times].map(t => (t.odt - StaticFixture.interval: Option[LocalDate])))

    test("subtracting two dates or two date-times yields an interval"):
        QueryCompiler.compile(from[Times].filter(t => (t.dt - t.dt) === StaticFixture.interval))
        QueryCompiler.compile(from[Times].filter(t => (t.ts - t.ts) === StaticFixture.interval))
        QueryCompiler.compile(from[Times].filter(t => (t.lts - t.lts) === StaticFixture.interval))
        QueryCompiler.compile(from[Times].filter(t => (t.dt - t.ts) === StaticFixture.interval))
        QueryCompiler.compile(from[Times].filter(t => (t.ts - t.dt) === StaticFixture.interval))
        QueryCompiler.compile(from[Times].filter(t => (t.odt - t.dt) === StaticFixture.interval))
        QueryCompiler.compile(from[Times].filter(t => (t.dt - t.ots) === StaticFixture.interval))

    test("subtracting two times yields an interval"):
        QueryCompiler.compile(from[Times].filter(t => (t.tm - t.tm) === StaticFixture.interval))
        QueryCompiler.compile(from[Times].filter(t => (t.ltm - t.ltm) === StaticFixture.interval))
        QueryCompiler.compile(from[Times].filter(t => (t.tm - t.ltm) === StaticFixture.interval))
        QueryCompiler.compile(from[Times].filter(t => (t.otm - t.tm) === StaticFixture.interval))

    test("the current date and time functions have fixed types"):
        QueryCompiler.compile(from[Times].map(_ => (currentDate(): LocalDate)))
        QueryCompiler.compile(from[Times].map(_ => (currentTimestamp(): OffsetDateTime)))
        QueryCompiler.compile(from[Times].map(_ => (localTimestamp(): LocalDateTime)))
        QueryCompiler.compile(from[Times].map(_ => (currentTime(): OffsetTime)))
        QueryCompiler.compile(from[Times].map(_ => (localTime(): LocalTime)))

    test("the current date and time functions print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Times].map(_ => (
                a = currentDate(),
                b = currentTime(),
                c = currentTimestamp(),
                d = localTime(),
                e = localTimestamp()
            )))),
            lines(
                "SELECT",
                """    CURRENT_DATE AS "c1",""",
                """    CURRENT_TIME AS "c2",""",
                """    CURRENT_TIMESTAMP AS "c3",""",
                """    LOCALTIME AS "c4",""",
                """    LOCALTIMESTAMP AS "c5"""",
                "FROM",
                """    "times" AS "t1""""
            )
        )

    test("extracting a date part yields an optional decimal"):
        QueryCompiler.compile(from[Times].map(t => (t.dt.year: Option[BigDecimal])))
        QueryCompiler.compile(from[Times].map(t => (t.dt.month: Option[BigDecimal])))
        QueryCompiler.compile(from[Times].map(t => (t.dt.day: Option[BigDecimal])))
        QueryCompiler.compile(from[Times].map(t => (t.ts.hour: Option[BigDecimal])))
        QueryCompiler.compile(from[Times].map(t => (t.tm.minute: Option[BigDecimal])))
        QueryCompiler.compile(from[Times].map(t => (t.ts.second: Option[BigDecimal])))
        QueryCompiler.compile(from[Times].map(t => (t.iv.day: Option[BigDecimal])))

    test("a conditional keeps datetime operands"):
        QueryCompiler.compile(from[Times].map(t => (if t.dt > t.dt then t.dt else t.dt: LocalDate)))
        QueryCompiler.compile(from[Times].map(t => (if t.ts > t.ts then t.ts else t.ts: OffsetDateTime)))
        QueryCompiler.compile(from[Times].map(t => (if t.lts > t.lts then t.lts else t.lts: LocalDateTime)))
        QueryCompiler.compile(from[Times].map(t => (if t.tm > t.tm then t.tm else t.tm: OffsetTime)))
        QueryCompiler.compile(from[Times].map(t => (if t.ltm > t.ltm then t.ltm else t.ltm: LocalTime)))
        QueryCompiler.compile(from[Times].map(t => (if t.dt > t.dt then t.odt else t.odt: Option[LocalDate])))
        QueryCompiler.compile(from[Times].map(t => (if t.ts > t.ts then t.ots else t.ots: Option[OffsetDateTime])))

    test("a conditional rejects incompatible branch types"):
        assert(compileErrors("""QueryCompiler.compile(from[Times].map(t => if t.dt > t.dt then t.dt else t.ts))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(from[Times].map(t => if t.dt > t.dt then t.dt else t.tm))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(from[Times].map(t => if t.dt > t.dt then t.ts else t.tm))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(from[Times].map(t => if t.dt > t.dt then t.dt else "2026-01-01"))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(from[Times].map(t => if t.ts > t.ts then t.ts else "2026-01-01"))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(from[Times].map(t => if t.tm > t.tm then t.tm else "12:00:00"))""").nonEmpty)

    test("date and time families do not mix in arithmetic"):
        assert(compileErrors("""QueryCompiler.compile(from[Times].map(t => t.dt + t.dt))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(from[Times].map(t => t.dt - t.tm))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(from[Times].map(t => t.tm - t.dt))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(from[Times].map(t => t.dt + 1))""").nonEmpty)

    test("a date part cannot be extracted from a plain string or number"):
        assert(compileErrors("""QueryCompiler.compile(from[Texts].map(t => t.s.year))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(from[Nums].map(n => n.i.day))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(from[Times].map(t => t.dt.hour))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(from[Times].map(t => t.tm.year))""").nonEmpty)