package sqala.test

import StaticFixture.*
import sqala.dialect.PostgresqlDialect
import sqala.metadata.Json
import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*

import scala.compiletime.testing.typeCheckErrors

class J7_JsonFunc extends munit.FunSuite:
    case class Doc(
        id: Int,
        body: String,
        meta: Json,
        ometa: Option[Json],
        obody: Option[String]
    )

    test("json scalar functions print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonSerialize(d.meta)))),
            lines(
                "SELECT",
                """    JSON_SERIALIZE("t1"."meta") AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => json(d.body)))),
            lines(
                "SELECT",
                """    JSON("t1"."body") AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonValue(d.meta, "$.name")))),
            lines(
                "SELECT",
                """    JSON_VALUE("t1"."meta", '$.name') AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonQuery(d.meta, "$.items")))),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.items') AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonExists filters rows"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].filter(d => jsonExists(d.meta, "$.name")).map(d => d.id))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1"""",
                "FROM",
                """    "doc" AS "t1"""",
                "WHERE",
                """    JSON_EXISTS("t1"."meta", '$.name')"""
            )
        )

    test("an optional operand keeps the optional result"):
        assertEquals(
            sql(QueryCompiler.compile(
                from[Doc].map(d => (a = jsonSerialize(d.ometa), b = json(d.obody), c = jsonValue(d.ometa, "$.a")))
            )),
            lines(
                "SELECT",
                """    JSON_SERIALIZE("t1"."ometa") AS "c1",""",
                """    JSON("t1"."obody") AS "c2",""",
                """    JSON_VALUE("t1"."ometa", '$.a') AS "c3"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonValue returning prints the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonValue[Int](d.meta, "$.a")))),
            lines(
                "SELECT",
                """    JSON_VALUE("t1"."meta", '$.a' RETURNING INTEGER) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonValue[Int](d.meta, "$.a", onEmpty = defaultOnEmpty(0))))),
            lines(
                "SELECT",
                """    JSON_VALUE("t1"."meta", '$.a' RETURNING INTEGER DEFAULT 0 ON EMPTY) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonValue and jsonQuery behavior clauses print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(
                from[Doc].map(d => (a = jsonValue(d.meta, "$.a", onEmpty = nullOnEmpty), b = jsonValue(d.meta, "$.a", onError = errorOnError)))
            )),
            lines(
                "SELECT",
                """    JSON_VALUE("t1"."meta", '$.a' NULL ON EMPTY) AS "c1",""",
                """    JSON_VALUE("t1"."meta", '$.a' ERROR ON ERROR) AS "c2"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(
                from[Doc].map(d => jsonQuery(d.meta, "$.a", wrapper = withArrayWrapper, quotes = keepQuotes, onEmpty = emptyArrayOnEmpty, onError = emptyObjectOnError))
            )),
            lines(
                "SELECT",
                """    JSON_QUERY("t1"."meta", '$.a' WITH ARRAY WRAPPER KEEP QUOTES EMPTY ARRAY ON EMPTY EMPTY OBJECT ON ERROR) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonValue passing prints the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(
                from[Doc].map(d => jsonValue[Int](d.meta, "$.a", passing = (d.id, "id")))
            )),
            lines(
                "SELECT",
                """    JSON_VALUE("t1"."meta", '$.a' PASSING "t1"."id" AS "id" RETURNING INTEGER) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonExists behavior prints the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(
                from[Doc].map(d => jsonExists(d.meta, "$.a", onError = trueOnError))
            )),
            lines(
                "SELECT",
                """    JSON_EXISTS("t1"."meta", '$.a' TRUE ON ERROR) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonObject prints one pair per key and value"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonObject((d.id, d.body))))),
            lines(
                "SELECT",
                """    JSON_OBJECT("t1"."id" VALUE "t1"."body") AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonObject(((d.id, d.body), (d.body, d.id)))))),
            lines(
                "SELECT",
                """    JSON_OBJECT("t1"."id" VALUE "t1"."body", "t1"."body" VALUE "t1"."id") AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("jsonArray prints scalar and tuple operands"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonArray(d.id)))),
            lines(
                "SELECT",
                """    JSON_ARRAY("t1"."id") AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonArray((d.id, d.body))))),
            lines(
                "SELECT",
                """    JSON_ARRAY("t1"."id", "t1"."body") AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonArray((d.id, (d.body, d.id)))))),
            lines(
                "SELECT",
                """    JSON_ARRAY("t1"."id", ("t1"."body", "t1"."id")) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("json aggregates print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(
                from[Doc].groupBy(d => d.id).map(d => (a = jsonArrayAgg(d.body, d.id.asc), b = jsonObjectAgg((d.body, d.id))))
            )),
            lines(
                "SELECT",
                """    JSON_ARRAYAGG("t1"."body" ORDER BY "t1"."id" ASC) AS "c1",""",
                """    JSON_OBJECTAGG("t1"."body" VALUE "t1"."id") AS "c2"""",
                "FROM",
                """    "doc" AS "t1"""",
                "GROUP BY",
                """    "t1"."id""""
            )
        )

    test("is json predicates print the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].filter(d => d.body.isJson).map(d => d.id))),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1"""",
                "FROM",
                """    "doc" AS "t1"""",
                "WHERE",
                """    "t1"."body" IS JSON"""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(
                from[Doc].filter(d => d.body.isJson && d.body.isJsonArray).map(d => d.id)
            )),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1"""",
                "FROM",
                """    "doc" AS "t1"""",
                "WHERE",
                """    "t1"."body" IS JSON AND "t1"."body" IS JSON ARRAY"""
            )
        )

    test("json result types are preserved"):
        val errors = typeCheckErrors(
            """import sqala.metadata.*
import sqala.static.dsl.*
case class Doc(id: Int, body: String, meta: Json, ometa: Option[Json], obody: Option[String])
def a = from[Doc].map(d => expect[Option[String]](jsonSerialize(d.meta)))
def b = from[Doc].map(d => expect[Option[Json]](json(d.body)))
def c = from[Doc].map(d => expect[Option[String]](jsonValue(d.meta, "$.a")))
def d = from[Doc].map(d => expect[Option[Int]](jsonValue[Int](d.meta, "$.a")))
def e = from[Doc].map(d => expect[Option[Int]](jsonValue[Option[Int]](d.meta, "$.a")))
def f = from[Doc].map(d => expect[Option[Json]](jsonQuery(d.meta, "$.a")))
def g = from[Doc].map(d => expect[Option[Boolean]](jsonExists(d.meta, "$.a")))
def h = from[Doc].map(d => expect[Option[Json]](jsonObject((d.id, d.body))))
def i = from[Doc].map(d => expect[Option[Json]](jsonArray((d.id, d.body))))
def j = from[Doc].filter(d => expect[Boolean](d.body.isJson))
def k = from[Doc].filter(d => expect[Option[Boolean]](d.obody.isJsonObject))
class Expect[T]:
    def apply[V](e: V)(using ev: V =:= T): V = e
def expect[T] = new Expect[T]
"""
        )
        assertEquals(errors.map(_.message), Nil)

    test("json functions reject invalid argument types"):
        val errors = typeCheckErrors(
            """import sqala.metadata.*
import sqala.static.dsl.*
case class Doc(id: Int, body: String, meta: Json)
def a = from[Doc].map(d => jsonSerialize(d.body))
def b = from[Doc].map(d => json(d.meta))
def c = from[Doc].map(d => jsonValue(d.body, "$.a"))
def d = from[Doc].map(d => jsonObject(((d.id, d.body), d.id)))
def e = from[Doc].map(d => jsonArray(Seq(1, 2)))
"""
        )
        assert(errors.nonEmpty)

    test("json behavior clauses validate variants"):
        val errors = typeCheckErrors(
            """import sqala.metadata.*
import sqala.static.dsl.*
import sqala.static.compiler.QueryCompiler
case class Doc(id: Int, body: String, meta: Json)
def a = QueryCompiler.compile(from[Doc].map(d => jsonValue(d.meta, "$.a", onError = emptyArrayOnError)))
def b = QueryCompiler.compile(from[Doc].map(d => jsonValue(d.meta, "$.a", onEmpty = defaultOnEmpty(0))))
def c = QueryCompiler.compile(from[Doc].map(d => jsonExists(d.meta, "$.a", onError = nullOnError)))
def d = QueryCompiler.compile(from[Doc].map(d => jsonValue[Int](d.meta, "$.a", onError = defaultOnError("x"))))
def e = QueryCompiler.compile(from[Doc].map(d => jsonValue[Int](d.meta, "$.a", onError = defaultOnError(d.id))))
"""
        )
        val messages = errors.map(_.message)
        assert(messages.exists(_.contains("The `jsonValue` `onError` clause accepts")), messages.mkString("\n"))
        assert(messages.exists(_.contains("The `defaultOnEmpty` value must have the same type as the `jsonValue` result")), messages.mkString("\n"))
        assert(messages.exists(_.contains("The `jsonExists` `onError` clause accepts")), messages.mkString("\n"))
        assert(messages.exists(_.contains("The `defaultOnError` value must have the same type as the `jsonValue` result")), messages.mkString("\n"))
        assert(messages.exists(_.contains("`defaultOnEmpty` and `defaultOnError` accept only value expressions")), messages.mkString("\n"))

    test("json aggregates reject nested aggregates and window operands"):
        val errors = typeCheckErrors(
            """import sqala.metadata.*
import sqala.static.dsl.*
import sqala.static.compiler.QueryCompiler
case class Doc(id: Int, body: String, meta: Json)
def a = QueryCompiler.compile(from[Doc].map(d => jsonArrayAgg(count(), d.id.asc)))
def b = QueryCompiler.compile(from[Doc].map(d => jsonArrayAgg(rank().over(), d.id.asc)))
def c = QueryCompiler.compile(from[Doc].map(d => jsonArrayAgg(d.body, count())))
"""
        )
        val messages = errors.map(_.message)
        assert(messages.exists(_.contains("Aggregate function calls cannot be nested")), messages.mkString("\n"))
        assert(messages.exists(_.contains("Aggregate function calls cannot contain window function calls")), messages.mkString("\n"))

    test("json constructors support onNull and array operands"):
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonObject((d.id, d.body), onNull = nullOnNull)))),
            lines(
                "SELECT",
                """    JSON_OBJECT("t1"."id" VALUE "t1"."body" NULL ON NULL) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(_ => jsonArray(Array(1, 2))))),
            lines(
                "SELECT",
                """    JSON_ARRAY(ARRAY[1, 2]) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(from[Doc].map(d => jsonArray(d.id, onNull = absentOnNull)))),
            lines(
                "SELECT",
                """    JSON_ARRAY("t1"."id" ABSENT ON NULL) AS "c1"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("json aggregates support sort order, onNull, window and filter"):
        assertEquals(
            sql(QueryCompiler.compile(
                from[Doc].groupBy(d => d.id).map(d =>
                    (a = jsonArrayAgg(d.body, d.id.desc, absentOnNull), b = jsonObjectAgg((d.body, d.id), nullOnNull))
                )
            )),
            lines(
                "SELECT",
                """    JSON_ARRAYAGG("t1"."body" ORDER BY "t1"."id" DESC ABSENT ON NULL) AS "c1",""",
                """    JSON_OBJECTAGG("t1"."body" VALUE "t1"."id" NULL ON NULL) AS "c2"""",
                "FROM",
                """    "doc" AS "t1"""",
                "GROUP BY",
                """    "t1"."id""""
            )
        )
        assertEquals(
            sql(QueryCompiler.compile(
                from[Doc].groupBy(d => d.id).map(d => jsonArrayAgg(d.body, d.id.asc).filter(d.id > 1))
            )),
            lines(
                "SELECT",
                """    JSON_ARRAYAGG("t1"."body" ORDER BY "t1"."id" ASC) FILTER (WHERE "t1"."id" > 1) AS "c1"""",
                "FROM",
                """    "doc" AS "t1"""",
                "GROUP BY",
                """    "t1"."id""""
            )
        )
        val windowSql = sql(QueryCompiler.compile(
            from[Doc].map(d => jsonObjectAgg((d.body, d.id)).over())
        ))
        assert(windowSql.contains("JSON_OBJECTAGG(\"t1\".\"body\" VALUE \"t1\".\"id\") OVER ()"), windowSql)

    test("jsonValue supports multiple passing arguments and default behaviors"):
        assertEquals(
            sql(QueryCompiler.compile(
                from[Doc].map(d =>
                    (a = jsonValue[Int](d.meta, "$.a", passing = ((d.id, "id"), (d.body, "name"))),
                     b = jsonValue[Int](d.meta, "$.a", onError = defaultOnError(0)))
                )
            )),
            lines(
                "SELECT",
                """    JSON_VALUE("t1"."meta", '$.a' PASSING "t1"."id" AS "id", "t1"."body" AS "name" RETURNING INTEGER) AS "c1",""",
                """    JSON_VALUE("t1"."meta", '$.a' RETURNING INTEGER DEFAULT 0 ON ERROR) AS "c2"""",
                "FROM",
                """    "doc" AS "t1""""
            )
        )

    test("json path must be a constant string expression"):
        val errors = typeCheckErrors(
            """import sqala.metadata.*
import sqala.static.dsl.*
import sqala.static.compiler.QueryCompiler
case class Doc(id: Int, body: String, meta: Json)
def q = QueryCompiler.compile(from[Doc].map(d => jsonValue(d.meta, d.body)))
"""
        )
        assert(errors.exists(_.message.contains("path must be a constant string expression")), errors.map(_.message))

    test("json expressions follow grouping rules"):
        val errors = typeCheckErrors(
            """import sqala.metadata.*
import sqala.static.dsl.*
import sqala.static.compiler.QueryCompiler
case class Doc(id: Int, body: String, meta: Json)
def a = QueryCompiler.compile(from[Doc].groupBy(d => d.id).map(d => jsonArray((d.id, d.body))))
def b = QueryCompiler.compile(from[Doc].groupBy(d => d.id).map(d => jsonSerialize(d.meta)))
"""
        )
        assert(errors.nonEmpty)