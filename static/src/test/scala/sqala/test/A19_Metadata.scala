package sqala.test

import sqala.dialect.PostgresqlDialect
import sqala.metadata.{autoInc, column, primaryKey, table}
import sqala.printer.StandardSqlPrinter
import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.statement.dml.Insert
import sqala.static.dsl.statement.query.{Query, TableQuery}

case class MetadataSimpleUser(id: Int, userName: String)

@table("USERS")
case class MetadataAnnotatedUser(
    @primaryKey @autoInc @column("ID") id: Int,
    @column("USER_NAME") userName: String
)

@table("MEMBERSHIP")
case class MetadataCompositeKey(
    @primaryKey groupId: Int,
    @primaryKey userId: Int,
    remark: String
)

case class MetadataGeneratedId(@primaryKey @autoInc id: Int, name: String)

object MetadataReusableQueries:
    inline def members =
        from[MetadataCompositeKey].filter(u => u.groupId == 1)

    inline def memberNames =
        members.map(u => (userId = u.userId, remark = u.remark))

    inline def projectedUserIds(q: TableQuery[MetadataSimpleUser]) =
        q.map(_.id)

    inline def simpleUsers =
        from[MetadataSimpleUser]

class A19_Metadata extends munit.FunSuite:
    private def createSql(f: StandardSqlPrinter => Unit): String =
        val printer = new StandardSqlPrinter:
            val standardEscapeStrings = true
        f(printer)
        printer.sql

    test("TableSchema derives table and column names"):
        assertEquals(
            QueryCompiler.compile(from[MetadataSimpleUser].map(u => u.userName)).sql(PostgresqlDialect),
            List(
                "SELECT",
                """    "t1"."user_name" AS "c1"""",
                "FROM",
                """    "metadata_simple_user" AS "t1""""
            ).mkString("\n")
        )
        assertEquals(
            QueryCompiler.compile(from[MetadataAnnotatedUser].map(u => (u.id, u.userName))).sql(PostgresqlDialect),
            List(
                "SELECT",
                """    "t1"."ID" AS "c1",""",
                """    "t1"."USER_NAME" AS "c2"""",
                "FROM",
                """    "USERS" AS "t1""""
            ).mkString("\n")
        )

    test("PrimaryKeyQueryCompiler builds primary key queries and deletes"):
        val instance = summon[PrimaryKeyQueryCompiler[MetadataAnnotatedUser]]
        val query = instance.createQueryTree(Seq(1), false)
        assertEquals(
            createSql(_.printQuery(query)),
            List(
                "SELECT",
                """    "ID",""",
                """    "USER_NAME"""",
                "FROM",
                """    "USERS"""",
                "WHERE",
                """    "ID" = 1"""
            ).mkString("\n")
        )
        assertEquals(
            createSql(_.printStatement(instance.createDeleteTree(Seq(1), false))),
            """DELETE FROM "USERS" WHERE "ID" = 1"""
        )

    test("PrimaryKeyQueryCompiler supports composite and multiple keys"):
        val instance = summon[PrimaryKeyQueryCompiler[MetadataAnnotatedUser]]
        val compositeInstance = summon[PrimaryKeyQueryCompiler[MetadataCompositeKey]]
        val composite = createSql(_.printQuery(compositeInstance.createQueryTree(Seq((2, 3)), false)))
        assert(composite.contains("\"group_id\" = 2"), composite)
        assert(composite.contains("\"user_id\" = 3"), composite)
        assert(composite.contains(" AND "), composite)
        val multiple = createSql(_.printQuery(instance.createQueryTree(Seq(1, 2), false)))
        assert(multiple.contains(" OR "), multiple)

    inline def wrappedFetch[T](inline query: Query[T]): Query[T] =
        QueryCompiler.compile[T](query)


    test("wrapped inline grouped projection"):
        val q = wrappedFetch(
            from[MetadataCompositeKey]
                .groupBy(u => u.userId)
                .map(u => (userId = u.userId, postCount = count()))
                .sortBy(t => t.userId)
        )
        assertEquals(
            q.sql(PostgresqlDialect),
            List(
                "SELECT",
                """    "t1"."user_id" AS "c1",""",
                """    COUNT(*) AS "c2"""",
                "FROM",
                """    "MEMBERSHIP" AS "t1"""",
                "GROUP BY",
                """    "t1"."user_id"""",
                "ORDER BY",
                """    "t1"."user_id" ASC"""
            ).mkString("\n")
        )

    test("query reuse through inline defs"):
        assertEquals(
            QueryCompiler.compile(MetadataReusableQueries.memberNames).sql(PostgresqlDialect),
            List(
                "SELECT",
                """    "t1"."user_id" AS "c1",""",
                """    "t1"."remark" AS "c2"""",
                "FROM",
                """    "MEMBERSHIP" AS "t1"""",
                "WHERE",
                """    "t1"."group_id" = 1"""
            ).mkString("\n")
        )

    test("query argument reuse through inline def accepts an entity source"):
        assertEquals(
            QueryCompiler.compile(MetadataReusableQueries.projectedUserIds(from[MetadataSimpleUser])).sql(PostgresqlDialect),
            List(
                "SELECT",
                """    "t1"."id" AS "c1"""",
                "FROM",
                """    "metadata_simple_user" AS "t1""""
            ).mkString("\n")
        )

    test("query argument reuse through inline def accepts an inline query value"):
        assertEquals(
            QueryCompiler.compile(MetadataReusableQueries.projectedUserIds(MetadataReusableQueries.simpleUsers)).sql(PostgresqlDialect),
            List(
                "SELECT",
                """    "t1"."id" AS "c1"""",
                "FROM",
                """    "metadata_simple_user" AS "t1""""
            ).mkString("\n")
        )

    test("Insert.bindGeneratedPrimaryKey replaces the autoInc field"):
        val entity = MetadataGeneratedId(0, "a")
        val bound = Insert.bindGeneratedPrimaryKey(42L, entity)
        assertEquals(bound, MetadataGeneratedId(42, "a"))
        assertEquals(entity, MetadataGeneratedId(0, "a"))