package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.test.StaticFixture.expect

/**
 * The numeric result lattice. `BigDecimal` beats `Double` beats `Float`
 * beats `Long` beats `Int`, an optional operand makes the result optional,
 * and the functions that always return a fixed SQL type are checked
 * against that type rather than the operand type.
 */
class T1_NumericLattice extends munit.FunSuite:
    test("addition picks the wider operand type"):
        QueryCompiler.compile(from[Nums].map(n => (n.i + n.i: Int)))
        QueryCompiler.compile(from[Nums].map(n => (n.i + n.l: Long)))
        QueryCompiler.compile(from[Nums].map(n => (n.l + n.i: Long)))
        QueryCompiler.compile(from[Nums].map(n => (n.i + n.f: Float)))
        QueryCompiler.compile(from[Nums].map(n => (n.f + n.i: Float)))
        QueryCompiler.compile(from[Nums].map(n => (n.i + n.d: Double)))
        QueryCompiler.compile(from[Nums].map(n => (n.d + n.i: Double)))
        QueryCompiler.compile(from[Nums].map(n => (n.i + n.bd: BigDecimal)))
        QueryCompiler.compile(from[Nums].map(n => (n.bd + n.i: BigDecimal)))
        QueryCompiler.compile(from[Nums].map(n => (n.l + n.f: Float)))
        QueryCompiler.compile(from[Nums].map(n => (n.f + n.d: Double)))
        QueryCompiler.compile(from[Nums].map(n => (n.d + n.bd: BigDecimal)))

    test("subtraction picks the wider operand type"):
        QueryCompiler.compile(from[Nums].map(n => (n.i - n.i: Int)))
        QueryCompiler.compile(from[Nums].map(n => (n.i - n.l: Long)))
        QueryCompiler.compile(from[Nums].map(n => (n.l - n.f: Float)))
        QueryCompiler.compile(from[Nums].map(n => (n.f - n.d: Double)))
        QueryCompiler.compile(from[Nums].map(n => (n.bd - n.d: BigDecimal)))

    test("multiplication picks the wider operand type"):
        QueryCompiler.compile(from[Nums].map(n => (n.i * n.i: Int)))
        QueryCompiler.compile(from[Nums].map(n => (n.i * n.l: Long)))
        QueryCompiler.compile(from[Nums].map(n => (n.i * n.f: Float)))
        QueryCompiler.compile(from[Nums].map(n => (n.i * n.d: Double)))
        QueryCompiler.compile(from[Nums].map(n => (n.i * n.bd: BigDecimal)))

    test("a literal widens the result just like a column does"):
        QueryCompiler.compile(from[Nums].map(n => (n.i + 1: Int)))
        QueryCompiler.compile(from[Nums].map(n => (n.i + 1L: Long)))
        QueryCompiler.compile(from[Nums].map(n => (n.i + 1.0f: Float)))
        QueryCompiler.compile(from[Nums].map(n => (n.i + 1.0: Double)))
        QueryCompiler.compile(from[Nums].map(n => (n.i + BigDecimal(1): BigDecimal)))

    test("an optional operand on either side makes the result optional"):
        QueryCompiler.compile(from[Nums].map(n => (n.oi + n.i: Option[Int])))
        QueryCompiler.compile(from[Nums].map(n => (n.i + n.oi: Option[Int])))
        QueryCompiler.compile(from[Nums].map(n => (n.oi + n.oi: Option[Int])))
        QueryCompiler.compile(from[Nums].map(n => (n.oi + n.od: Option[Double])))
        QueryCompiler.compile(from[Nums].map(n => (n.od + n.d: Option[Double])))
        QueryCompiler.compile(from[Nums].map(n => (n.oi + n.bd: Option[BigDecimal])))
        QueryCompiler.compile(from[Nums].map(n => (n.oi - n.l: Option[Long])))
        QueryCompiler.compile(from[Nums].map(n => (n.oi * n.f: Option[Float])))

    test("an optional literal makes the result optional"):
        QueryCompiler.compile(from[Nums].map(n => (n.i + Option(1): Option[Int])))
        QueryCompiler.compile(from[Nums].map(n => (n.oi + 1L: Option[Long])))

    test("division and modulo follow the numeric lattice while mod and round return a decimal"):
        QueryCompiler.compile(from[Nums].map(n => (n.i / n.i: Int)))
        QueryCompiler.compile(from[Nums].map(n => (n.d / n.d: Double)))
        QueryCompiler.compile(from[Nums].map(n => (n.i % n.i: Int)))
        QueryCompiler.compile(from[Nums].map(n => (mod(n.i, n.i): Option[BigDecimal])))
        QueryCompiler.compile(from[Nums].map(n => (round(n.d, 2): Option[BigDecimal])))

    test("unary signs and abs keep the operand type"):
        QueryCompiler.compile(from[Nums].map(n => (+n.i: Int)))
        QueryCompiler.compile(from[Nums].map(n => (-n.i: Int)))
        QueryCompiler.compile(from[Nums].map(n => (-n.bd: BigDecimal)))
        QueryCompiler.compile(from[Nums].map(n => (-n.oi: Option[Int])))
        QueryCompiler.compile(from[Nums].map(n => (abs(n.i): Int)))
        QueryCompiler.compile(from[Nums].map(n => (abs(n.od): Option[Double])))

    test("floor and ceil yield an optional decimal regardless of the operand"):
        QueryCompiler.compile(from[Nums].map(n => (floor(n.i): Option[BigDecimal])))
        QueryCompiler.compile(from[Nums].map(n => (floor(n.d): Option[BigDecimal])))
        QueryCompiler.compile(from[Nums].map(n => (ceil(n.bd): Option[BigDecimal])))
        QueryCompiler.compile(from[Nums].map(n => (ceil(n.od): Option[BigDecimal])))

    test("the floating point functions yield an optional decimal"):
        QueryCompiler.compile(from[Nums].map(n => (sin(n.i): Option[BigDecimal])))
        QueryCompiler.compile(from[Nums].map(n => (sqrt(n.d): Option[BigDecimal])))
        QueryCompiler.compile(from[Nums].map(n => (power(n.i, 2): Option[BigDecimal])))
        QueryCompiler.compile(from[Nums].map(n => (ln(n.f): Option[BigDecimal])))

    test("count yields a long and sum and avg an optional decimal"):
        QueryCompiler.compile(from[Nums].map(_ => (count(): Long)))
        QueryCompiler.compile(from[Nums].map(n => (count(n.i): Long)))
        QueryCompiler.compile(from[Nums].map(n => (count(n.oi): Long)))
        QueryCompiler.compile(from[Nums].map(n => (countDistinct(n.i): Long)))
        QueryCompiler.compile(from[Nums].map(n => (sum(n.i): Option[BigDecimal])))
        QueryCompiler.compile(from[Nums].map(n => (sum(n.bd): Option[BigDecimal])))
        QueryCompiler.compile(from[Nums].map(n => (avg(n.i): Option[BigDecimal])))
        QueryCompiler.compile(from[Nums].map(n => (stddevPop(n.d): Option[BigDecimal])))

    test("max and min keep the operand type but make it optional"):
        QueryCompiler.compile(from[Nums].map(n => (max(n.i): Option[Int])))
        QueryCompiler.compile(from[Nums].map(n => (min(n.i): Option[Int])))
        QueryCompiler.compile(from[Nums].map(n => (max(n.oi): Option[Int])))
        QueryCompiler.compile(from[Nums].map(n => (min(n.bd): Option[BigDecimal])))
        QueryCompiler.compile(from[Texts].map(t => (max(t.s): Option[String])))
        QueryCompiler.compile(from[Texts].map(t => (anyValue(t.s): Option[String])))

    test("a window function keeps the type of its aggregate"):
        QueryCompiler.compile(from[Nums].map(_ => (count().over(): Long)))
        QueryCompiler.compile(from[Nums].map(_ => (rowNumber().over(): Long)))
        QueryCompiler.compile(from[Nums].map(n => (sum(n.i).over(): Option[BigDecimal])))
        QueryCompiler.compile(from[Nums].map(n => (max(n.i).over(): Option[Int])))

    test("numeric operators and functions reject non-numeric operands"):
        assert(compileErrors("""QueryCompiler.compile(from[Texts].map(t => t.s - t.s))""").contains("Types String and String cannot be subtracted"))
        assert(compileErrors("""QueryCompiler.compile(from[Texts].map(t => t.s * t.s))""").contains("Type String cannot be converted to SQL numeric"))
        assert(compileErrors("""QueryCompiler.compile(from[Texts].map(t => t.s / t.s))""").contains("Type String cannot be converted to SQL numeric"))
        assert(compileErrors("""QueryCompiler.compile(from[Texts].map(t => abs(t.s)))""").contains("Type String cannot be converted to SQL numeric"))
        assert(compileErrors("""QueryCompiler.compile(from[Texts].map(t => sum(t.s)))""").contains("Type String cannot be converted to SQL numeric"))
        assert(compileErrors("""QueryCompiler.compile(from[Nums].map(n => n.i + new Thread))""").contains("Types Int and Thread cannot be added"))