package sqala.test

import StaticFixture.*
import sqala.dialect.PostgresqlDialect
import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*
import sqala.static.dsl.table.*

import scala.compiletime.testing.typeCheckErrors

class G3_GraphTable extends munit.FunSuite:
    case class Person(id: Int, name: String, age: Int)
    case class Friendship(personAId: Int, personBId: Int, since: Long)

    val friendGraph = createGraph("friend_graph")(
        person = vertex[Person]("person"),
        friends = edge[Friendship]("friendship")
    )

    test("graphTable prints the expected sql"):
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    graphTable(friendGraph)(g =>
                        g.matching(
                            ("a" is g.person) |-|
                            ("f" is g.friends.filter(f => f.personAId > 1)) |->|
                            ("b" is g.person)
                        ).filter(p => p.a.id > 1)
                        .columns(p => (personA = p.a.name, personB = p.b.name, since = p.f.since))
                    )
                ).map(r => r)
            )),
            lines(
                "SELECT",
                """    "t4"."c1" AS "c1",""",
                """    "t4"."c2" AS "c2",""",
                """    "t4"."c3" AS "c3"""",
                "FROM",
                "    GRAPH_TABLE(",
                """        "friend_graph"""",
                "        MATCH",
                """            ("t1" IS "person") -["t2" IS "friendship" WHERE "t2"."person_a_id" > 1]-> ("t3" IS "person")""",
                "        WHERE",
                """            "t1"."id" > 1""",
                "        COLUMNS(",
                """            "t1"."name" AS "c1",""",
                """            "t3"."name" AS "c2",""",
                """            "t2"."since" AS "c3"""",
                "        )",
                """    ) AS "t4""""
            )
        )

    test("graph columns keep their field types"):
        val errors = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.table.*
import sqala.static.compiler.QueryCompiler
case class Person(id: Int, name: String, age: Int)
case class Friendship(personAId: Int, personBId: Int, since: Long)
val friendGraph = createGraph("friend_graph")(
    person = vertex[Person]("person"),
    friends = edge[Friendship]("friendship")
)
def q = QueryCompiler.compile(from(graphTable(friendGraph)(g =>
    g.matching(("a" is g.person) |-| ("f" is g.friends) |->| ("b" is g.person))
        .columns(p => (personA = p.a.name, since = p.f.since, oid = p.b.id))
)).map(r => (r.personA: String, r.since: Long, r.oid: Int)))
"""
        )
        assertEquals(errors.map(_.message), Nil)

    test("graphTable prints all edge direction symbols"):
        val pattern1 = sql(QueryCompiler.compile(
            from(
                graphTable(friendGraph)(g =>
                    g.matching(("a" is g.person) |-| ("f" is g.friends) |->| ("b" is g.person))
                        .columns(p => (x = p.a.id))
                )
            )
        ))
        assert(pattern1.contains("""-["t2" IS "friendship"]-> ("t3" IS "person")"""), pattern1)
        val pattern2 = sql(QueryCompiler.compile(
            from(
                graphTable(friendGraph)(g =>
                    g.matching(("a" is g.person) |~| ("f" is g.friends) |~| ("b" is g.person))
                        .columns(p => (x = p.a.id))
                )
            )
        ))
        assert(pattern2.contains("""~["t2" IS "friendship"]~ ("t3" IS "person")"""), pattern2)
        val pattern3 = sql(QueryCompiler.compile(
            from(
                graphTable(friendGraph)(g =>
                    g.matching(("a" is g.person) |<-| ("f" is g.friends) |~>| ("b" is g.person))
                        .columns(p => (x = p.a.id))
                )
            )
        ))
        assert(pattern3.contains("""<-["t2" IS "friendship"]~> ("t3" IS "person")"""), pattern3)
        val pattern4 = sql(QueryCompiler.compile(
            from(
                graphTable(friendGraph)(g =>
                    g.matching(("a" is g.person) |<~| ("f" is g.friends) |-| ("b" is g.person))
                        .columns(p => (x = p.a.id))
                )
            )
        ))
        assert(pattern4.contains("""<~["t2" IS "friendship"]- ("t3" IS "person")"""), pattern4)

    test("graphTable supports edge quantifiers"):
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    graphTable(friendGraph)(g =>
                        g.matching(("a" is g.person) |-| ("f" is g.friends.*) |->| ("b" is g.person))
                            .columns(p => (x = p.a.id))
                    )
                )
            )).contains("""-["t2" IS "friendship"]->* ("t3" IS "person")"""),
            true
        )
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    graphTable(friendGraph)(g =>
                        g.matching(("a" is g.person) |-| ("f" is g.friends.+) |->| ("b" is g.person))
                            .columns(p => (x = p.a.id))
                    )
                )
            )).contains("""-["t2" IS "friendship"]->+ ("t3" IS "person")"""),
            true
        )
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    graphTable(friendGraph)(g =>
                        g.matching(("a" is g.person) |-| ("f" is g.friends.?) |->| ("b" is g.person))
                            .columns(p => (x = p.a.id))
                    )
                )
            )).contains("""-["t2" IS "friendship"]->? ("t3" IS "person")"""),
            true
        )
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    graphTable(friendGraph)(g =>
                        g.matching(("a" is g.person) |-| ("f" is g.friends.between(1, 10)) |->| ("b" is g.person))
                            .columns(p => (x = p.a.id))
                    )
                )
            )).contains("""-["t2" IS "friendship"]->{1,10} ("t3" IS "person")"""),
            true
        )
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    graphTable(friendGraph)(g =>
                        g.matching(("a" is g.person) |-| ("f" is g.friends.least(3)) |->| ("b" is g.person))
                            .columns(p => (x = p.a.id))
                    )
                )
            )).contains("""-["t2" IS "friendship"]->{3,} ("t3" IS "person")"""),
            true
        )
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    graphTable(friendGraph)(g =>
                        g.matching(("a" is g.person) |-| ("f" is g.friends.most(10)) |->| ("b" is g.person))
                            .columns(p => (x = p.a.id))
                    )
                )
            )).contains("""-["t2" IS "friendship"]->{,10} ("t3" IS "person")"""),
            true
        )
        assertEquals(
            sql(QueryCompiler.compile(
                from(
                    graphTable(friendGraph)(g =>
                        g.matching(("a" is g.person) |-| ("f" is g.friends.at(3)) |->| ("b" is g.person))
                            .columns(p => (x = p.a.id))
                    )
                )
            )).contains("""-["t2" IS "friendship"]->{3} ("t3" IS "person")"""),
            true
        )

    test("graphTable works laterally"):
        assertEquals(
            sql(QueryCompiler.compile(
                from[Person].crossJoinLateral(_ =>
                    graphTable(friendGraph)(g =>
                        g.matching(("a" is g.person) |-| ("f" is g.friends) |->| ("b" is g.person))
                            .columns(p => (x = p.a.id))
                    )
                ).map((p, r) => (p.id, r.x))
            )),
            lines(
                "SELECT",
                """    "t1"."id" AS "c1",""",
                """    "t5"."c1" AS "c2"""",
                "FROM",
                """    "person" AS "t1"""",
                "    CROSS JOIN LATERAL GRAPH_TABLE(",
                """        "friend_graph"""",
                "        MATCH",
                """            ("t2" IS "person") -["t3" IS "friendship"]-> ("t4" IS "person")""",
                "        COLUMNS(",
                """            "t2"."id" AS "c1"""",
                "        )",
                """    ) AS "t5""""
            )
        )

    test("graphTable rejects unknown labels and invalid filter types"):
        val errors = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.table.*
import sqala.static.compiler.QueryCompiler
case class Person(id: Int, name: String, age: Int)
case class Friendship(personAId: Int, personBId: Int, since: Long)
val friendGraph = createGraph("friend_graph")(
    person = vertex[Person]("person"),
    friends = edge[Friendship]("friendship")
)
def q1 = QueryCompiler.compile(from(graphTable(friendGraph)(g =>
    g.matching(("a" is g.unknown) |-| ("f" is g.friends) |->| ("b" is g.person))
        .columns(p => (x = p.a.id))
)))
def q2 = QueryCompiler.compile(from(graphTable(friendGraph)(g =>
    g.matching(("a" is g.person) |-| ("f" is g.friends.filter(f => f.personAId)) |->| ("b" is g.person))
        .columns(p => (x = p.a.id))
)))
"""
        )
        assert(errors.nonEmpty)