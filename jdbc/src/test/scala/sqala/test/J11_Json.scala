package sqala.test

import sqala.jdbc.*
import sqala.metadata.Json
import sqala.static.dsl.*
import sqala.static.ext.dsl.*
import sqala.test.JdbcFixture.*

/**
 * PostgreSQL execution probes for the JSON DSL: scalar functions,
 * constructors, aggregates and JSON_TABLE. Runs against a live
 * PostgreSQL 17+ instance and compares JSON results whitespace-insensitive,
 * since the server may reformat constructed JSON text.
 */
class J11_Json_Postgresql extends munit.FunSuite:
    private def db: JdbcContext =
        pgContext

    private def norm(value: Option[Json]): Option[String] =
        value.map(_.value.replaceAll("\\s", ""))

    override def beforeAll(): Unit =
        runPgDdl(pgJsonDdl*)
        db.execute(sql"delete from j_doc")
        db.insert(JDoc(1, Json("""{"a":1,"name":"Alice","items":[1,2,3]}"""), None))
        db.insert(JDoc(2, Json("""{"a":2,"name":"Bob","items":[4,5]}"""), Some(Json("""{"a":9}"""))))

    test("jsonValue returning extracts a typed scalar"):
        assertEquals(
            db.fetch(from(JDoc).map(d => (id = d.id, v = jsonValue[Int](d.doc, "$.a")))).sortBy(_.id).map(_.v),
            List(Some(1), Some(2))
        )

    test("jsonValue defaults to a string scalar"):
        assertEquals(
            db.fetch(from(JDoc).map(d => (id = d.id, v = jsonValue(d.doc, "$.name")))).sortBy(_.id).map(_.v),
            List(Some("Alice"), Some("Bob"))
        )

    test("jsonValue onEmpty null yields none for a missing path"):
        assertEquals(
            db.fetch(from(JDoc).filter(d => d.id === 1).map(d => jsonValue[Int](d.doc, "$.missing", onEmpty = nullOnEmpty))),
            List(None)
        )

    test("jsonValue onEmpty default yields the fallback for a missing path"):
        assertEquals(
            db.fetch(from(JDoc).filter(d => d.id === 1).map(d => jsonValue[Int](d.doc, "$.missing", onEmpty = defaultOnEmpty(0)))),
            List(Some(0))
        )

    test("jsonExists filters rows by path presence"):
        assertEquals(
            db.fetch(from(JDoc).filter(d => jsonExists(d.doc, "$.name")).map(d => d.id)).sorted,
            List(1, 2)
        )
        assertEquals(
            db.fetch(from(JDoc).filter(d => jsonExists(d.doc, "$.missing")).map(d => d.id)),
            Nil
        )

    test("jsonQuery extracts a json fragment"):
        assertEquals(
            norm(db.fetch(from(JDoc).filter(d => d.id === 1).map(d => jsonQuery(d.doc, "$.items"))).head),
            Some("[1,2,3]")
        )
        assertEquals(
            norm(db.fetch(from(JDoc).filter(d => d.id === 2).map(d => jsonQuery(d.doc, "$.items"))).head),
            Some("[4,5]")
        )

    test("jsonSerialize renders a json document as text"):
        assertEquals(
            db.fetch(from(JDoc).filter(d => d.id === 1).map(d => jsonSerialize(d.doc))).head.map(_.replaceAll("\\s", "")),
            Some("""{"a":1,"name":"Alice","items":[1,2,3]}""")
        )

    test("json parses a string literal into a json document"):
        assertEquals(
            norm(db.fetch(from(JDoc).filter(d => d.id === 1).map(_ => json("""{"x":1}"""))).head),
            Some("""{"x":1}""")
        )

    test("jsonObject constructs a document from pairs"):
        assertEquals(
            norm(db.fetch(from(JDoc).filter(d => d.id === 1).map(d => jsonObject(("id", d.id)))).head),
            Some("""{"id":1}""")
        )

    test("jsonArray constructs an array from a tuple"):
        assertEquals(
            norm(db.fetch(from(JDoc).filter(d => d.id === 1).map(d => jsonArray((d.id, jsonValue(d.doc, "$.name"))))).head),
            Some("""[1,"Alice"]""")
        )

    test("jsonArrayAgg aggregates values into an array"):
        assertEquals(
            norm(db.fetch(from(JDoc).groupBy(d => d.id - d.id).map((_, d) => jsonArrayAgg(d.id, d.id.asc))).head),
            Some("[1,2]")
        )

    test("jsonObjectAgg aggregates pairs into a document"):
        assertEquals(
            norm(db.fetch(from(JDoc).groupBy(d => d.id - d.id).map((_, d) => jsonObjectAgg((jsonValue(d.doc, "$.name"), d.id)))).head),
            Some("""{"Alice":1,"Bob":2}""")
        )

    test("jsonTable expands a json array into rows"):
        assertEquals(
            db.fetch(from(jsonTable("""[{"a":1},{"a":2}]""", "$[*]", columns((a = pathColumn[Int]("$.a"))))).map(t => t.a)),
            List(Some(1), Some(2))
        )

    test("jsonTable passing binds a path variable"):
        assertEquals(
            db.fetch(from(jsonTable("""[{"a":1},{"a":2}]""", "$[*] ? (@.a > $x)", columns((a = pathColumn[Int]("$.a"))), passing = (1, "x"))).map(t => t.a)),
            List(Some(2))
        )

    test("jsonTable nested path expands nested columns"):
        assertEquals(
            db.fetch(from(jsonTable("""{"obj":{"b":"hi"}}""", "$", columns((n = nestedColumns("$.obj")((b = pathColumn[String]("$.b"))))))).map(t => t.b)),
            List(Some("hi"))
        )