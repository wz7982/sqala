package sqala.test

import sqala.metadata.{Geometry, Interval, Json, Point}
import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.test.StaticFixture.expect

import java.time.LocalDateTime

/**
 * Conditional expressions. Scala `if` compiles to SQL `CASE`, `nullIf`
 * widens with `Return`, `getOrElse` drops the `Option` wrapper, and
 * `as` always yields an optional target type.
 */
class T3_Conditional extends munit.FunSuite:
    test("a conditional keeps compatible numeric branch types"):
        QueryCompiler.compile(from[Nums].map(n => (if n.i > 0 then n.i else n.i: Int)))
        QueryCompiler.compile(from[Nums].map(n => (if n.i > 0 then n.l else n.l: Long)))
        QueryCompiler.compile(from[Nums].map(n => (if n.i > 0 then n.d else n.d: Double)))
        QueryCompiler.compile(from[Nums].map(n => (if n.i > 0 then n.bd else n.bd: BigDecimal)))
        QueryCompiler.compile(from[Nums].map(n => (if n.i > 0 then n.oi else n.oi: Option[Int])))
        QueryCompiler.compile(from[Nums].map(n => (if n.i > 0 then n.od else n.od: Option[Double])))

    test("nested branches keep the branch type"):
        QueryCompiler.compile(from[Nums].map(n => (if n.i > 0 then n.l else if n.i > 1 then n.l else n.l: Long)))
        QueryCompiler.compile(from[Nums].map(n => (if n.i > 0 then n.bd else if n.i > 1 then n.bd else n.bd: BigDecimal)))
        QueryCompiler.compile(from[Nums].map(n => (if n.i > 0 then n.od else if n.i > 1 then n.od else n.od: Option[Double])))

    test("a conditional keeps the family type for non-numeric branches"):
        QueryCompiler.compile(from[Texts].map(t => (if t.b then t.s else t.s: String)))
        QueryCompiler.compile(from[Texts].map(t => (if t.b then t.b else t.b: Boolean)))
        QueryCompiler.compile(from[Texts].map(t => (if t.b then t.os else t.os: Option[String])))
        QueryCompiler.compile(from[Extras].filter(e => (if e.js === e.js then e.js else e.js) === StaticFixture.sampleJson))
        QueryCompiler.compile(from[Times].filter(t => (if t.dt > t.dt then t.iv else t.iv) === StaticFixture.interval))

    test("a conditional keeps geometry branches"):
        QueryCompiler.compile(from[Geo].filter(g => (if g.p === g.p then g.p else g.p) === g.p))
        QueryCompiler.compile(from[Geo].filter(g => (if g.p === g.p then g.ls else g.ls) === g.ls))
        QueryCompiler.compile(from[Geo].map(g => (if g.p === g.p then g.op else g.op: Option[Point])))

    test("a conditional keeps a custom field type"):
        QueryCompiler.compile(from[Customs].map(c => (if c.st === c.st then c.st else c.st: Status)))
        QueryCompiler.compile(from[Customs].map(c => (if c.st === c.st then c.ost else c.ost: Option[Status])))

    test("a conditional keeps array branches"):
        QueryCompiler.compile(from[Extras].map(e => (if e.js === e.js then e.arr else e.arr: Array[Int])))
        QueryCompiler.compile(from[Extras].map(e => (if e.js === e.js then e.arrd else e.arrd: Array[Double])))
        QueryCompiler.compile(from[Extras].map(e => (if e.js === e.js then e.oarr else e.oarr: Option[Array[Int]])))

    test("getOrElse drops the Option wrapper when the fallback is non-null"):
        QueryCompiler.compile(from[Nums].map(n => (n.oi.getOrElse(1): Int)))
        QueryCompiler.compile(from[Nums].map(n => (n.oi.getOrElse(n.i): Int)))
        QueryCompiler.compile(from[Nums].map(n => (n.od.getOrElse(1): Double)))
        QueryCompiler.compile(from[Texts].map(t => (t.os.getOrElse("x"): String)))
        QueryCompiler.compile(from[Customs].map(c => (c.ost.getOrElse(c.st): Status)))

    test("a conditional keeps the Option wrapper when a fallback is optional"):
        QueryCompiler.compile(from[Nums].map(n => (if n.oi.isDefined then n.oi else n.oi: Option[Int])))
        QueryCompiler.compile(from[Nums].map(n => (if n.oi.isDefined then Some(n.i) else n.oi: Option[Int])))
        QueryCompiler.compile(from[Nums].map(n => (if n.oi.isDefined then Some(1L) else None: Option[Long])))
        QueryCompiler.compile(from[Texts].map(t => (if t.os.isDefined then t.os else t.os: Option[String])))

    test("nullIf always yields an optional result"):
        QueryCompiler.compile(from[Nums].map(n => (nullIf(n.i, 1): Option[Int])))
        QueryCompiler.compile(from[Nums].map(n => (nullIf(n.oi, 1): Option[Int])))
        QueryCompiler.compile(from[Nums].map(n => (nullIf(n.i, n.l): Option[Long])))
        QueryCompiler.compile(from[Texts].map(t => (nullIf(t.s, "x"): Option[String])))

    test("concatenation keeps the string type and its optionality"):
        QueryCompiler.compile(from[Texts].map(t => (t.s ++ t.s: String)))
        QueryCompiler.compile(from[Texts].map(t => (t.s ++ "x": String)))
        QueryCompiler.compile(from[Texts].map(t => (t.os ++ t.s: Option[String])))
        QueryCompiler.compile(from[Texts].map(t => (t.s ++ t.os: Option[String])))

    test("a cast always yields an optional target type"):
        QueryCompiler.compile(from[Nums].map(n => (n.i.as[String]: Option[String])))
        QueryCompiler.compile(from[Nums].map(n => (n.d.as[Int]: Option[Int])))
        QueryCompiler.compile(from[Nums].map(n => (n.i.as[Long]: Option[Long])))
        QueryCompiler.compile(from[Nums].map(n => (n.i.as[BigDecimal]: Option[BigDecimal])))
        QueryCompiler.compile(from[Nums].map(n => (n.oi.as[String]: Option[String])))
        QueryCompiler.compile(from[Texts].map(t => (t.s.as[Json]: Option[Json])))
        QueryCompiler.compile(from[Texts].map(t => (t.s.as[LocalDateTime]: Option[LocalDateTime])))

    test("incompatible branch types are rejected"):
        assert(compileErrors("""QueryCompiler.compile(from[Nums].map(n => if n.i > 0 then n.i else "x"))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(from[Nums].map(n => nullIf(n.i, "x")))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(from[Customs].map(c => if c.st === c.st then c.st else "Active"))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(from[Times].map(t => if t.dt > t.dt then t.dt else t.tm))""").nonEmpty)

    test("a cast only targets a type the source can convert to"):
        assert(compileErrors("""QueryCompiler.compile(from[Texts].map(t => t.s.as[Int]))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(from[Nums].map(n => n.i.as[Json]))""").nonEmpty)
        assert(compileErrors("""QueryCompiler.compile(from[Nums].map(n => n.i.as[LocalDateTime]))""").nonEmpty)