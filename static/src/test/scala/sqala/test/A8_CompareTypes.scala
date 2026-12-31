package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.test.StaticFixture.messages

/**
 * Type compatibility of the comparison operators, organised by the
 * `CanCompare` instance that admits each pair. Optional operands are
 * covered on both sides, and the result type must widen to
 * `Option[Boolean]` whenever either side is optional.
 */
class A8_CompareTypes extends munit.FunSuite:
    private def plain(e: Boolean): Boolean = e

    private def optional(e: Option[Boolean]): Option[Boolean] = e

    test("numeric operands compare across every numeric type"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.i === t.i))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.i === t.l))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.i === t.f))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.i === t.d))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.i === t.bd))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.l === t.i))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.l === t.f))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.l === t.d))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.l === t.bd))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.f === t.i))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.f === t.d))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.f === t.bd))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.d === t.i))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.d === t.bd))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.bd === t.i))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.bd === t.bd))"), "")

    test("numeric operands accept an optional expression on either side"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.oi === t.i))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.i === t.oi))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.oi === t.oi))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.oi === t.od))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.od === t.bd))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.oi === 1))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.i === Option(1)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.oi === Option(1)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Nums].map(t => t.i === Option(1.0)))"), "")

    test("an optional operand widens the comparison result to Option[Boolean]"):
        QueryCompiler.compile(from[Nums].map(t => (t.i === 1: Boolean)))
        QueryCompiler.compile(from[Nums].map(t => (t.i === t.l: Boolean)))
        QueryCompiler.compile(from[Nums].map(t => (t.oi === 1: Option[Boolean])))
        QueryCompiler.compile(from[Nums].map(t => (t.i === t.oi: Option[Boolean])))
        QueryCompiler.compile(from[Nums].map(t => (t.oi === t.oi: Option[Boolean])))
        QueryCompiler.compile(from[Nums].map(t => (t.i === Option(1): Option[Boolean])))

    test("string and boolean operands compare within their own family"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => t.s === t.s))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => t.s === \"x\"))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => t.os === t.s))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => t.s === t.os))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => t.os === t.os))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => t.os === Option(\"x\")))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => t.b === t.b))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => t.b === true))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => t.ob === t.b))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => t.b === t.ob))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Texts].map(t => t.ob === t.ob))"), "")

    test("cross-family operands are rejected"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Texts].map(t => t.s === t.b))")),
            List("Cannot compare types String and Boolean.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(t => t.id === t.name))")),
            List("Cannot compare types Int and String.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(t => t.id === t.birth))")),
            List("Cannot compare types Int and java.time.LocalDate.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Wide].map(t => t.flag === t.id))")),
            List("Cannot compare types Boolean and Int.")
        )

    test("date operands compare with an optional expression on either side"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.dt === t.dt))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.dt === t.odt))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.odt === t.dt))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.odt === t.odt))"), "")
        QueryCompiler.compile(from[Times].map(t => (t.dt === t.dt: Boolean)))
        QueryCompiler.compile(from[Times].map(t => (t.dt === t.odt: Option[Boolean])))
        QueryCompiler.compile(from[Times].map(t => (t.odt === t.dt: Option[Boolean])))
        QueryCompiler.compile(from[Times].map(t => (t.odt === t.odt: Option[Boolean])))

    test("date-time operands compare across both representations"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.ts === t.ts))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.ts === t.lts))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.lts === t.ts))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.lts === t.lts))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.ts === t.olts))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.olts === t.ts))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.ots === t.lts))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.lts === t.ots))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.ots === t.olts))"), "")
        QueryCompiler.compile(from[Times].map(t => (t.ts === t.lts: Boolean)))
        QueryCompiler.compile(from[Times].map(t => (t.ts === t.olts: Option[Boolean])))

    test("time operands compare across both representations"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.tm === t.tm))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.tm === t.ltm))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.ltm === t.tm))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.ltm === t.ltm))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.tm === t.oltm))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.oltm === t.tm))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.otm === t.ltm))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.ltm === t.otm))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.otm === t.oltm))"), "")
        QueryCompiler.compile(from[Times].map(t => (t.tm === t.ltm: Boolean)))
        QueryCompiler.compile(from[Times].map(t => (t.tm === t.oltm: Option[Boolean])))

    test("date and time families do not mix with each other"):
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Times].map(t => t.dt === t.ts))")),
            List("Cannot compare types java.time.LocalDate and java.time.OffsetDateTime.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Times].map(t => t.dt === t.tm))")),
            List("Cannot compare types java.time.LocalDate and java.time.OffsetTime.")
        )
        assertEquals(
            messages(compileErrors("QueryCompiler.compile(from[Times].map(t => t.ts === t.tm))")),
            List("Cannot compare types java.time.OffsetDateTime and java.time.OffsetTime.")
        )

    test("date, date-time and time operands compare with strings in both directions"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Cross].map(t => t.dt === t.s))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Cross].map(t => t.s === t.dt))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Cross].map(t => t.ts === t.s))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Cross].map(t => t.s === t.ts))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Cross].map(t => t.tm === t.s))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Cross].map(t => t.s === t.tm))"), "")

    test("a string comparison against a date accepts an optional operand on either side"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Cross].map(t => t.odt === t.s))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Cross].map(t => t.dt === t.os))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Cross].map(t => t.odt === t.os))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Cross].map(t => t.os === t.dt))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Cross].map(t => t.s === t.odt))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Cross].map(t => t.os === t.odt))"), "")
        QueryCompiler.compile(from[Cross].map(t => (t.dt === t.s: Boolean)))
        QueryCompiler.compile(from[Cross].map(t => (t.dt === t.os: Option[Boolean])))
        QueryCompiler.compile(from[Cross].map(t => (t.odt === t.s: Option[Boolean])))

    test("interval operands compare with an optional expression on either side"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.iv === t.iv))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.iv === t.oiv))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.oiv === t.iv))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.oiv === t.oiv))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.iv === StaticFixture.interval))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Times].map(t => t.oiv === Option(StaticFixture.interval)))"), "")
        QueryCompiler.compile(from[Times].map(t => (t.iv === t.iv: Boolean)))
        QueryCompiler.compile(from[Times].map(t => (t.iv === t.oiv: Option[Boolean])))

    test("json operands compare with an optional expression on either side"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].map(t => t.js === t.js))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].map(t => t.js === t.ojs))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].map(t => t.ojs === t.js))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].map(t => t.ojs === t.ojs))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].map(t => t.js === StaticFixture.sampleJson))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].map(t => t.ojs === Option(StaticFixture.sampleJson)))"), "")
        QueryCompiler.compile(from[Extras].map(t => (t.js === t.js: Boolean)))
        QueryCompiler.compile(from[Extras].map(t => (t.js === t.ojs: Option[Boolean])))
        QueryCompiler.compile(from[Extras].map(t => (t.ojs === t.js: Option[Boolean])))
        QueryCompiler.compile(from[Extras].map(t => (t.ojs === t.ojs: Option[Boolean])))

    test("a json comparison result composes with other boolean expressions"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].map(t => (t.js === t.js) && t.oarr.isEmpty))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].map(t => (t.js === t.ojs) || t.ojs.isEmpty))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].filter(t => t.js === t.js))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].filter(t => t.js === t.ojs))"), "")
        QueryCompiler.compile(from[Extras].map(t => ((t.js === t.js) && t.oarr.isEmpty: Boolean)))
        QueryCompiler.compile(from[Extras].map(t => ((t.js === t.ojs) && t.oarr.isEmpty: Option[Boolean])))

    test("every geometry type compares with every other geometry type"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => t.g === t.p))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => t.p === t.g))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => t.ls === t.p))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => t.p === t.ls))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => t.pg === t.p))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => t.p === t.pg))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => t.mp === t.p))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => t.p === t.mp))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => t.mls === t.p))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => t.p === t.mls))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => t.mpg === t.p))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => t.p === t.mpg))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => t.gc === t.p))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => t.p === t.gc))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => t.p === t.p))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => t.op === t.p))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => t.p === t.op))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => t.op === t.op))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Geo].map(t => t.op === t.g))"), "")
        QueryCompiler.compile(from[Geo].map(t => (t.p === t.g: Boolean)))
        QueryCompiler.compile(from[Geo].map(t => (t.p === t.op: Option[Boolean])))
        QueryCompiler.compile(from[Geo].map(t => (t.op === t.p: Option[Boolean])))

    test("array operands compare element by element"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].map(t => t.arr === t.arr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].map(t => t.arr === t.arrd))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].map(t => t.arrd === t.arr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].map(t => t.arr === Array(1, 2)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].map(t => Array(1, 2) === t.arr))"), "")
        QueryCompiler.compile(from[Extras].map(t => (t.arr === t.arr: Boolean)))
        QueryCompiler.compile(from[Extras].map(t => (t.arr === t.arrd: Boolean)))

    test("array operands accept an optional array on either side"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].map(t => t.arr === t.oarr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].map(t => t.oarr === t.arr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].map(t => t.oarr === t.oarr))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].map(t => t.arr === Option(Array(1, 2))))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Extras].map(t => t.oarr === Array(1, 2)))"), "")
        QueryCompiler.compile(from[Extras].map(t => (t.arr === t.oarr: Option[Boolean])))
        QueryCompiler.compile(from[Extras].map(t => (t.oarr === t.arr: Option[Boolean])))
        QueryCompiler.compile(from[Extras].map(t => (t.oarr === t.oarr: Option[Boolean])))

    test("array comparison rejects incompatible element types"):
        assert(compileErrors("QueryCompiler.compile(from[Extras].map(t => t.arr === Array(\"x\")))").contains("Cannot compare types Int and String"))
        assert(compileErrors("QueryCompiler.compile(from[Extras].map(t => t.arr === t.geo))").contains("Cannot compare types Array[Int] and sqala.metadata.Point"))

    test("a custom field compares with its own type in every optional position"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Customs].map(t => t.st === t.st))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Customs].map(t => t.st === t.ost))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Customs].map(t => t.ost === t.st))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Customs].map(t => t.ost === t.ost))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Customs].map(t => t.st === Status.Active))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Customs].map(t => Status.Active === t.st))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Customs].map(t => t.st === Option(Status.Active)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Customs].map(t => t.ost === Status.Active))"), "")
        QueryCompiler.compile(from[Customs].map(t => (t.st === t.st: Boolean)))
        QueryCompiler.compile(from[Customs].map(t => (t.st === t.ost: Option[Boolean])))
        QueryCompiler.compile(from[Customs].map(t => (t.ost === t.st: Option[Boolean])))
        QueryCompiler.compile(from[Customs].map(t => (t.ost === t.ost: Option[Boolean])))

    test("a custom field does not compare with its underlying representation"):
        assert(compileErrors("QueryCompiler.compile(from[Customs].map(t => t.st === \"Active\"))").contains("Cannot compare types sqala.test.Status and String"))
        assert(compileErrors("QueryCompiler.compile(from[Customs].map(t => \"Active\" === t.st))").contains("Cannot compare types String and sqala.test.Status"))

    test("a tuple compares element by element across numeric types"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (w.id, w.score) === (1, 2L)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (w.id, w.name) === (w.id, w.name)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (w.id, w.name) > (1, \"x\")))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => (w.id, w.name, w.flag) === (1, \"x\", true)))"), "")
        QueryCompiler.compile(from[Wide].map(w => ((w.id, w.name) === (1, "x"): Boolean)))
        QueryCompiler.compile(from[Wide].map(w => ((w.id, w.score) === (1, 2L): Option[Boolean])))

    test("a single-element tuple compares by its element type"):
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => Tuple1(w.id) === Tuple1(1)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => Tuple1(w.id) === Tuple1(2L)))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => Tuple1(w.name) === Tuple1(\"x\")))"), "")
        assertEquals(compileErrors("QueryCompiler.compile(from[Wide].map(w => Tuple1(w.score) === Tuple1(1L)))"), "")
        QueryCompiler.compile(from[Wide].map(w => (Tuple1(w.id) === Tuple1(1): Boolean)))
        QueryCompiler.compile(from[Wide].map(w => (Tuple1(w.score) === Tuple1(1L): Option[Boolean])))

    test("a tuple comparison rejects an arity or element mismatch"):
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => (w.id, w.name) === (1, \"x\", 2)))").nonEmpty)
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => (w.id, w.name) === Tuple1(1)))").nonEmpty)
        assert(compileErrors("QueryCompiler.compile(from[Wide].map(w => Tuple1(w.id) === Tuple1(\"x\")))").contains("Cannot compare types Int and String"))