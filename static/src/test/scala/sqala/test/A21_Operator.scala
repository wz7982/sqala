package sqala.test

import sqala.static.dsl.*
import sqala.static.dsl.given

import scala.compiletime.testing.typeCheckErrors

class A21_Operator extends munit.FunSuite:
    test("CanCompare supports compatible scalar and optional types"):
        summon[CanCompare[Int, Long]]
        summon[CanCompare[Option[Int], Int]]
        summon[CanCompare[Option[String], String]]

    test("Relation wraps the boolean result when operands are optional"):
        val intRelation = summon[Relation[Int, Long]]
        summon[intRelation.R =:= Boolean]
        val optionalIntRelation = summon[Relation[Option[Int], Int]]
        summon[optionalIntRelation.R =:= Option[Boolean]]
        val optionalStringRelation = summon[Relation[Option[String], String]]
        summon[optionalStringRelation.R =:= Option[Boolean]]

    test("Plus and Minus compute the wider result type"):
        val intPlus = summon[Plus[Int, Long]]
        summon[intPlus.R =:= Long]
        val optionalPlus = summon[Plus[Option[Int], Double]]
        summon[optionalPlus.R =:= Option[Double]]
        val stringPlus = summon[Plus[Option[String], String]]
        summon[stringPlus.R =:= Option[String]]
        val intMinus = summon[Minus[Int, Long]]
        summon[intMinus.R =:= Long]

    test("Return and CoalesceReturn compute compatible result types"):
        val intReturn = summon[Return[Int, Long]]
        summon[intReturn.R =:= Long]
        val stringReturn = summon[Return[Option[String], String]]
        summon[stringReturn.R =:= Option[String]]

    test("In supports scalar and sequence operands"):
        val scalarIn = summon[In[Int, Int]]
        summon[scalarIn.R =:= Boolean]
        val sequenceIn = summon[In[Option[Int], List[Int]]]
        summon[sequenceIn.R =:= Option[Boolean]]

    inline def hasCanEqual[A, B](using inline c: CanEqual[A, B]): Boolean =
        true

    test("CanEqual given wraps CanCompare and resolves in an inline context"):
        assert(hasCanEqual[Int, Int])
        assert(hasCanEqual[Int, Long])
        assert(hasCanEqual[Option[Int], Int])
        assert(hasCanEqual[Option[Int], Option[Int]])
        assert(hasCanEqual[String, Option[String]])
        assert(hasCanEqual[(Int, String), (Int, String)])

    test("Union checks query row compatibility"):
        val scalarUnion = summon[Union[Int, Option[Long]]]
        summon[scalarUnion.R =:= Option[Long]]
        val tupleUnion = summon[Union[(Int, Option[String]), (Option[Long], String)]]
        summon[tupleUnion.R =:= (Option[Long], Option[String])]
        val invalidUnion = typeCheckErrors("summon[sqala.static.dsl.Union[Int, String]]")
        assert(invalidUnion.nonEmpty)

    test("operator extensions preserve inferred result types"):
        val errors = typeCheckErrors("""import sqala.static.dsl.*
val equal: Boolean = 1 === 2
val optionalEqual: Option[Boolean] = Option(1) === 2
val notEqual: Option[Boolean] = Option(1) <> 2
val notDistinct: Boolean = Option(1) <=> 2
val optionalSum: Option[Int] = Option(1) + 2
val intDividedByOption: Option[Long] = 2 / Option(1L)
val optionDividedByInt: Option[Long] = Option(1) / 2L
val intModuloOption: Option[Long] = 2 % Option(1L)
val ascending: Option[Int] = Option(1).asc
""")
        assertEquals(errors, Nil)