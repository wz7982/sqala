package sqala.test

import sqala.static.dsl.*

import scala.NamedTuple.NamedTuple
import scala.compiletime.testing.typeCheckErrors

class A17_DslSurface extends munit.FunSuite:
    test("ToOption distinguishes tuples, tuple1, named tuples and other types"):
        val intOption = summon[ToOption[Int]]
        summon[intOption.R =:= Option[Int]]
        val optionalOption = summon[ToOption[Option[Int]]]
        summon[optionalOption.R =:= Option[Int]]
        val tuple1Option = summon[ToOption[Tuple1[Int]]]
        summon[tuple1Option.R =:= (Option[Int] *: EmptyTuple)]
        val tupleOption = summon[ToOption[(Int, String)]]
        summon[tupleOption.R =:= (Option[Int] *: Option[String] *: EmptyTuple)]
        type Labels = "id" *: "name" *: EmptyTuple
        type Values = Int *: String *: EmptyTuple
        val namedTupleOption = summon[ToOption[NamedTuple[Labels, Values]]]
        summon[namedTupleOption.R =:= NamedTuple[Labels, (Option[Int] *: Option[String] *: EmptyTuple)]]

    test("localized DSL signatures type-check"):
        val errors = typeCheckErrors("""import sqala.static.dsl.*
import sqala.static.dsl.statement.dml.*
import sqala.static.dsl.statement.query.*
import scala.language.strictEquality
case class JoinLeft(id: Int)
case class JoinRight(id: Int, leftId: Int)
val joined = from[JoinLeft].join[JoinRight].on((left, right) => left.id === right.leftId)
val crossed = from[JoinLeft].crossJoin[JoinRight]
val windowed: Long = rank().over(partitionBy(1).sortBy(2).rows(currentRow))
val ranged: Long = rank().over(partitionBy(1).sortBy(2).range(1.preceding))
val listAll: Boolean = allOf(List(1, 2))(i => 1 === i)
val listAny: Option[Boolean] = anyOf(List(1, 2))(i => Option(1) === i)
val inserts: Insert[Int] = insert[JoinLeft](u => u.id).values(Seq(1))
val updates = update[JoinLeft].set(u => u.id := 2).where(u => u.id === 1)
val deletes = delete[JoinLeft].where(u => u.id === 1)
val casted: Option[String] = 1.as[String]
val interval: sqala.metadata.Interval = 1.year
val dateYear: Option[BigDecimal] = java.time.LocalDate.of(2020, 1, 1).year
val rawValue: Option[Boolean] = rawExpr"TRUE".as[Boolean]
val nullIfPlain: Option[Int] = nullIf(1, 2)
val nullIfWidened: Option[Long] = nullIf(1, 2L)
val nullIfOptional: Option[String] = nullIf(Option("x"), "y")
val maxValue: Option[Int] = max(1)
val aggFilter: Option[BigDecimal] = sum(1).filter(true)
def predicates(q: Query[Int]): (Boolean, QuantifiedSubquery[Int], QuantifiedSubquery[Int]) = (exists(q), any(q), all(q))
def anyComparison(q: Query[Int]): Boolean = 1 === any(q)
def allComparison(q: Query[Int]): Boolean = 1 === all(q)
def groupingItems = (grouping(1), cube(1, 2), rollup(1, 2), groupingSets((), 1, 2))
""")
        assertEquals(errors.map(_.message), Nil)

    test("groupBySets, conditional clauses and recursive table constraints"):
        val errors = typeCheckErrors("""import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*
case class GroupItem(id: Int)
def groupSets(t: TableQuery[GroupItem]) =
    t.groupBySets(e => groupingSets(e.id)).havingIf(true)(e => e.?.id === 1).map(e => e.?.id)
def mapped(t: TableQuery[GroupItem]): SelectQuery[Int] =
    t.map(e => e.id)
def sortedIf(t: TableQuery[GroupItem]) =
    t.sortByIf(true)(e => e.id)
def connectBySingle(t: TableQuery[GroupItem]) =
    t.connectBy((a, b) => a.id === b.id)
""")
        assertEquals(errors.map(_.message), Nil)
        val invalidRecursive = typeCheckErrors("""import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*
case class GroupItem(id: Int)
case class GroupOther(id: Int)
def connectByJoined(t: TableQuery[(GroupItem, GroupOther)]) =
    t.connectBy((a, b) => true)
""")
        assert(invalidRecursive.nonEmpty)
        val invalidPreMap = typeCheckErrors("""import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*
def badPreMap(c: ConnectBy[Int, Int]) =
    c.preMap(x => x)((x, prior, level) => "bad")
""")
        assert(invalidPreMap.nonEmpty)

    test("condition clauses require SqlBoolean callbacks"):
        val errors = typeCheckErrors("""import sqala.static.dsl.*
import sqala.static.dsl.statement.dml.*
import sqala.static.dsl.statement.query.*
import sqala.static.dsl.table.*
case class Item(id: Int)
case class Other(id: Int)
def filterBad(t: TableQuery[Item]) = t.filter(e => e.id)
def filterIfBad(t: TableQuery[Item]) = t.filterIf(true)(e => e.id)
def withFilterBad(t: TableQuery[Item]) = t.withFilter(e => e.id)
def havingBad(t: TableQuery[Item]) = t.groupBy(e => e.id).having(e => e.id)
def havingIfBad(t: TableQuery[Item]) = t.groupBy(e => e.id).havingIf(true)(e => e.id)
def onBad = from[Item].join[Other].on((a, b) => a.id)
def updateWhereBad = update[Item].where(e => e.id)
def deleteWhereBad = delete[Item].where(e => e.id)
def connectByBad(t: TableQuery[Item]) = t.connectBy((a, b) => a.id)
def startWithBad(c: ConnectBy[Item, Item]) = c.startWith(e => e.id)
""")
        assertEquals(errors.size, 10)

    test("tuple row callbacks must be destructured explicitly"):
        val errors = typeCheckErrors("""import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*
import sqala.static.compiler.QueryCompiler
case class LeftItem(id: Int)
case class RightItem(leftId: Int)
def bad = QueryCompiler.compile(
    from[LeftItem].join[RightItem].on(a => a._1.id === a._2.leftId)
)
""")
        assert(errors.exists(_.message.contains("Wrong number of parameters, expected: 2")), errors)

    test("table subqueries reject tuple row types"):
        val errors = typeCheckErrors("""import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*
case class SubUser(id: Int, name: String)
def bad = from(from[SubUser].map(u => (u.id, u.name)))
val badValues = from(Seq((1, "a")))
""")
        assert(errors.size >= 2, errors)

    test("from and table helper reject tuple entity types"):
        val fromErrors = typeCheckErrors("""import sqala.static.dsl.*
def bad = from[(Int, String)]
""")
        assert(fromErrors.nonEmpty)
        val tableErrors = typeCheckErrors("""import sqala.static.dsl.*
val bad = tableRef[(Int, String)]
""")
        assert(tableErrors.nonEmpty)

    test("WithBuilder and ConnectBy localized signatures type-check"):
        val errors = typeCheckErrors("""import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*
import sqala.static.dsl.table.*
case class CteLeft(id: Int)
case class CteRight(id: Int)
def connectByPreMap(c: ConnectBy[Int, Int]) =
    c.preMap(x => x)((x, prior, level) => x + prior + level)
def cteAdded: WithBuilder[(WithItem[CteLeft], WithItem[CteRight])] =
    withQuery(from[CteLeft]).add(q1 => from[CteRight])
def cteBuilder: WithQuery[(CteLeft, CteRight)] =
    withQuery(from[CteLeft]).add(q1 => from[CteRight]).query((q1, q2) => from(q1).join(q2).on((a, b) => a.id === b.id))
""")
        assertEquals(errors.map(_.message), Nil)