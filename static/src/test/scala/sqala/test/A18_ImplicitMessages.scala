package sqala.test

import sqala.metadata.*
import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*

import java.time.{LocalDate, LocalDateTime, LocalTime}
import scala.compiletime.testing.typeCheckErrors

class A18_ImplicitMessages extends munit.FunSuite:
    private def assertMessages(
        errors: List[scala.compiletime.testing.Error],
        expected: List[String]
    ): Unit =
        expected.foreach: message =>
            assert(
                errors.exists(_.message.contains(message)),
                s"expected message containing [$message], got:\n${errors.map(_.message).mkString("\n---\n")}"
            )

    test("contravariant constraints accept subtype value types"):
        val _ = summon[SqlNumber[Some[Int]]]
        val _ = summon[SqlDate[Some[LocalDate]]]
        val _ = summon[SqlDateTime[Some[LocalDateTime]]]
        val _ = summon[SqlTime[Some[LocalTime]]]
        val _ = summon[SqlString[Some[String]]]
        val _ = summon[SqlBoolean[Some[Boolean]]]
        val _ = summon[SqlJson[Some[Json]]]
        val _ = summon[SqlGeometry[Some[Geometry]]]
        val _ = summon[SqlInterval[Some[Interval]]]
        val _ = summon[AsSqlExpr[Some[Int]]]
        val _ = summon[AsSqlExprs[(Some[Int], String)]]
        val _ = summon[CanCompare[Some[Int], Int]]
        val relation = summon[Relation[Some[Int], Int]]
        summon[relation.R =:= Option[Boolean]]
        val _ = summon[Plus[Some[Int], Int]]
        val _ = summon[Minus[Some[Int], Int]]
        val _ = summon[Return[Some[Int], Int]]
        val _ = summon[In[Int, Some[Int]]]
        val _ = summon[In[Int, List[Int]]]
        val _ = summon[In[Int, Vector[Int]]]
        val _ = summon[In[Int, SelectQuery[Int]]]
        val _ = summon[In[Int, Query[Int]]]
        val _ = summon[Cast[Some[Int], String]]
        val _ = summon[ExtractDate[Some[LocalDate]]]
        val _ = summon[ExtractTime[Some[LocalTime]]]

    test("implicitNotFound messages use consistent style"):
        val errors = typeCheckErrors(
            """import sqala.metadata.*
import sqala.static.dsl.*
import sqala.static.dsl.table.*
def a = summon[SqlNumber[Thread]]
def b = summon[SqlDate[Thread]]
def c = summon[SqlDateTime[Thread]]
def d = summon[SqlTime[Thread]]
def e = summon[SqlString[Thread]]
def f = summon[SqlBoolean[Thread]]
def g = summon[SqlJson[Thread]]
def h = summon[SqlGeometry[Thread]]
def i = summon[SqlInterval[Thread]]
def j = summon[AsSqlExpr[Thread]]
def k = summon[AsSqlExprs[Thread]]
def l = summon[CanCompare[Thread, String]]
def m = summon[Plus[Int, String]]
def n = summon[In[Int, String]]
def o = summon[Cast[Int, Thread]]
def p = summon[ExtractDate[Thread]]
def q = summon[ExtractTime[Thread]]
def r = summon[AsTable[Thread]]
def s = summon[AsLateralTable[Thread]]
"""
        )
        assertMessages(
            errors,
            List(
                "Type Thread cannot be converted to SQL numeric.",
                "Type Thread cannot be converted to SQL date.",
                "Type Thread cannot be converted to SQL timestamp.",
                "Type Thread cannot be converted to SQL time.",
                "Type Thread cannot be converted to SQL string.",
                "Type Thread cannot be converted to SQL boolean.",
                "Type Thread cannot be converted to SQL JSON.",
                "Type Thread cannot be converted to SQL geometry.",
                "Type Thread cannot be converted to SQL interval.",
                "Type Thread cannot be converted to an SQL expression.",
                "Cannot compare types Thread and String.",
                "Types Int and String cannot be added.",
                "Cannot use type String as an in operand of type Int.",
                "Cannot convert type Int to type Thread.",
                "The argument type should be a date/datetime or interval type, but got Thread.",
                "The argument type should be a time/datetime or interval type, but got Thread.",
                "Type Thread cannot be converted to a table. Supported table sources are: an entity type parameter (`from[T]`), `tableRef[T]`, a query subquery, a values sequence, or a WITH item. The row type of a table source must not be a tuple; use a NamedTuple, case class DTO, or a single value instead.",
                "Type Thread cannot be converted to a lateral table. Only query subqueries are supported, and their row type must not be a tuple; use a NamedTuple, case class DTO, or a single value instead."
            )
        )