package sqala.test

import sqala.parser.SqlParser
import sqala.static.dsl.*
import sqala.static.dsl.statement.query.Query
import sqala.static.dsl.table.*

import scala.compiletime.testing.typeCheckErrors

case class AsTableTestUser(id: Int, name: String)
case class AsTableTestPost(id: Int, userId: Int)

class A15_AsTable extends munit.FunSuite:
    test("table source maps to the entity row type"):
        val source = summon[AsTable[Table[AsTableTestUser]]]
        summon[source.R =:= AsTableTestUser]

    test("table source rejects tuple rows"):
        val errors = typeCheckErrors(
            "summon[sqala.static.dsl.table.AsTable[sqala.static.dsl.table.Table[(Int, String)]]]"
        )
        assert(errors.nonEmpty)
        assert(errors.exists(_.message.contains("must not be a tuple")), errors)
        assert(errors.exists(_.message.contains("use a NamedTuple")), errors)

    test("table helper rejects tuple rows"):
        val errors = typeCheckErrors("""import sqala.static.dsl.tableRef
tableRef[(Int, String)]
""")
        assert(errors.nonEmpty)

    test("values source maps to the element row type"):
        val values = summon[AsTable[Seq[AsTableTestUser]]]
        summon[values.R =:= AsTableTestUser]

    test("values source rejects tuple rows"):
        val errors = typeCheckErrors(
            "summon[sqala.static.dsl.table.AsTable[Seq[(Int, String)]]]"
        )
        assert(errors.nonEmpty)
        assert(errors.exists(_.message.contains("must not be a tuple")), errors)
        assert(errors.exists(_.message.contains("use a NamedTuple")), errors)

    test("lateral table supports non-tuple subqueries only"):
        val lateral = summon[AsLateralTable[Query[Int]]]
        summon[lateral.R =:= Int]
        val errors = typeCheckErrors("summon[sqala.static.dsl.table.AsLateralTable[Seq[Int]]]")
        assert(errors.nonEmpty)
        val tupleErrors = typeCheckErrors(
            "summon[sqala.static.dsl.table.AsLateralTable[sqala.static.dsl.statement.query.Query[(Int, String)]]]"
        )
        assert(tupleErrors.nonEmpty)
        assert(tupleErrors.exists(_.message.contains("must not be a tuple")), tupleErrors)

    test("subquery source maps non-tuple rows to their projected row type"):
        val query = summon[AsTable[Query[String]]]
        summon[query.R =:= String]

    test("subquery source rejects tuple rows"):
        val errors = typeCheckErrors(
            "summon[sqala.static.dsl.table.AsTable[sqala.static.dsl.statement.query.Query[(Int, String)]]]"
        )
        assert(errors.nonEmpty)
        assert(errors.exists(_.message.contains("must not be a tuple")), errors)
        assert(errors.exists(_.message.contains("use a NamedTuple")), errors)

    test("query stores its compiled SQL query"):
        val sqlQuery = SqlParser.parseQuery("SELECT 1")
        val query = new Query[Int](sqlQuery)
        assert(query.query eq sqlQuery)

    test("unsupported source is rejected"):
        val errors = typeCheckErrors("summon[sqala.static.dsl.table.AsTable[Int]]")
        assert(errors.nonEmpty)