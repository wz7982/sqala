package sqala.test

import sqala.dialect.PostgresqlDialect
import sqala.parser.SqlParser
import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*

class Q12_Query extends munit.FunSuite:
    test("query renders its sql query at runtime"):
        val sqlQuery = SqlParser.parseQuery("SELECT 1")
        val query = new Query[Int](sqlQuery)
        assertEquals(query.sql(PostgresqlDialect), "SELECT\n    1")

    test("query subclasses build the expected hierarchy"):
        summon[TableQuery[Int] <:< SelectQuery[Int]]
        summon[SelectQuery[Int] <:< Query[Int]]
        summon[SetQuery[Int] <:< Query[Int]]
        summon[RecursiveQuery[Int] <:< Query[Int]]
        summon[WithQuery[Int] <:< Query[Int]]