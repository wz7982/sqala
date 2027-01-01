package sqala.test

import scala.compiletime.testing.typeCheckErrors

class A22_Semantic extends munit.FunSuite:
    private def assertMessages(
        found: List[scala.compiletime.testing.Error],
        expected: List[String]
    ): Unit =
        found.foreach: error =>
            assert(!error.message.contains("Method `"), error.message)
        expected.foreach: text =>
            assert(
                found.exists(_.message.contains(text)),
                s"expected message containing [$text], got:\n${found.map(_.message).mkString("\n---\n")}"
            )

    test("valid semantic queries compile"):
        val found = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.statement.query.*
import sqala.static.dsl.statement.dml.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String, age: Int, score: Option[Long] = None)
case class Post(id: Int, userId: Int, title: String)
def q1 = QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => u.age + 1))
def q2 = QueryCompiler.compile(from[User].groupBy(u => u.age + 1).map(u => (u.age + 1) * 2))
def q3 = QueryCompiler.compile(from[User].groupBy(u => (u.id, u.name)).map(u => (u.id, u.name)))
def q4 = QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => count(u.name)))
def q5 = QueryCompiler.compile(from[User].groupBy(u => u.age).having(u => u.age > 1).map(u => count()))
def q6 = QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => (grouping(u.age), count())))
def q7 = QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => count().over(partitionBy(u.age))))
def q8 = QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => (u.age, count())).sortBy((age, c) => (age, c + 1)))
def q9 = QueryCompiler.compile(from[User].groupBySets(u => groupingSets((), u.id, (u.id, u.name))).map(u => (u.?.id, count())))
def q10 = QueryCompiler.compile(from[User].groupBySets(u => cube(u.id, u.name)).map(_ => count()))
def q11 = QueryCompiler.compile(from[User].map(u => count().over()))
def q12 = QueryCompiler.compile(from[User].map(u => count(count()).over()))
def q13 = QueryCompiler.compile(from[User].map(u => sum(u.age).filter(u.age > 0).filter(u.id > 0)))
def q14 = QueryCompiler.compile(from[User].map(u => count().over(sortBy(u.id).range(1.preceding))))
def q15 = QueryCompiler.compile(from[User].map(u => from[Post].filter(p => p.userId === u.id).map(p => max(p.id)).asExpr))
def q16 = QueryCompiler.compile(from[User].map(u => from[Post].map(p => p.id).take(1).asExpr))
def q17 = QueryCompiler.compile(from[User].map(u => from[Post].map(p => p.id).take(0).asExpr))
def q18 = QueryCompiler.compile(from[User].filter(u => u.id === from[Post].map(p => p.userId).take(1).asExpr))
def q19 = QueryCompiler.compile(from[User].filter(u => (u.id, u.name).in(from[Post].map(p => (p.userId, p.title)))))
def q20 = QueryCompiler.compile(from[User].filter(u => u.id.in((1, u.age, from[Post].map(p => max(p.userId)).asExpr))))
def q21 = QueryCompiler.compile(from[User].filter(u => exists(from[Post].map(p => (p.id, p.userId)))))
def q22 = QueryCompiler.compile(from[User].filter(u => u.id === any(from[Post].map(p => p.userId))))
def q23 = QueryCompiler.compile(from[User].sortBy(u => u.id).takeWithTies(1))
def q24 = QueryCompiler.compile(update[User].set(u => u.id := 1).set(u => u.name := "a"))
def q25 = QueryCompiler.compile(from[User].map(u => sum(u.age).filter(u.age > 0).over()))
def q26 = QueryCompiler.compile(from[User].groupBySets(u => groupingSets(u.id)).having(u => u.?.id === 1).map(u => (u.?.id, count())))
def q27 = QueryCompiler.compile(from[User].join[Post].on((u, p) => u.id === p.userId).groupBy((u, p) => u.id).map((u, p) => (u.id, count())))
def q28 = QueryCompiler.compile(from[User].map(u => from[Post].map(p => count(u.id)).take(1).asExpr))
def q29 = QueryCompiler.compile(from[User].map(u => from[Post].map(p => count(u.id) + count(p.id)).asExpr))
def q30 = QueryCompiler.compile(update[User].set(u => u.score := from[User].map(x => x.score).take(1).asExpr))
def q31 = QueryCompiler.compile(from[User].map(u => from[Post].map(p => sum(p.id + u.age)).asExpr))
def q32 = QueryCompiler.compile(from[User].map(u => (u.id, u.name) === from[User].map(x => (x.id, x.name)).take(1).asExpr))
def q33 = QueryCompiler.compile(from[User].filter(u => (u.id, u.name) == any(from[Post].map(p => (p.userId, p.title)))))
def q34 = QueryCompiler.compile(from[User].filter(u => (u.id, u.name) != all(from[Post].map(p => (p.userId, p.title)))))
"""
        )
        assertEquals(found.map(_.message), Nil)

    test("invalid grouping and query clauses report semantic errors"):
        val found = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.statement.query.*
import sqala.static.dsl.statement.dml.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String, age: Int, score: Option[Long] = None)
case class Post(id: Int, userId: Int, title: String)
def q1 = QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => u.name))
def q2 = QueryCompiler.compile(from[User].groupBy(u => u.age + u.id).map(u => u.id + u.age))
def q3 = QueryCompiler.compile(from[User].groupBy(u => (u.age + 1) * 2).map(u => u.age + 1))
def q4 = QueryCompiler.compile(from[User].groupBy(u => u.age).having(u => u.name > 1).map(u => count()))
def q5 = QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => grouping(u.name)))
def q6 = QueryCompiler.compile(from[User].groupBy(u => u.age).having(u => count().over() > 1).map(u => count()))
def q7 = QueryCompiler.compile(from[User].groupBy(u => u.age).having(u => count(count()) > 1).map(u => count()))
def q8 = QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => count(count())))
def q9 = QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => count().over(partitionBy(u.name))))
def q10 = QueryCompiler.compile(from[User].groupBySets(u => groupingSets((), u.id, (u.id, u.name))).map(u => (u.?.age, count())))
def q11 = QueryCompiler.compile(from[User].groupBySets(u => rollup(u.id, 1)).map(_ => count()))
def q12 = QueryCompiler.compile(from[User].groupBy(u => (u.id, u.name)).map(u => u))
"""
        )
        assertMessages(
            found,
            List(
                """Column "name" must appear in `groupBy` or be used in an aggregate function""",
                """Column "age" must appear in `groupBy` or be used in an aggregate function""",
                "Arguments to `grouping` must be grouping expressions of the associated query level",
                "Window functions are not allowed in `having`",
                "Aggregate function calls cannot be nested",
                "Window function calls cannot contain ungrouped column references",
                "Scalar values are not allowed in `groupBySets`"
            )
        )

    test("constant conditional query branches are still validated"):
        val found = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.compiler.QueryCompiler
case class User(id: Int, age: Int)
inline def q = from[User].groupBy(_.age + 1)
def a = QueryCompiler.compile(if true then q.map(_.age + 1) else q.map(_.age))
def b = QueryCompiler.compile(if false then q.map(_.age) else q.map(_.age + 1))
"""
        )
        assert(found.length == 2, found.map(_.message).mkString("\n"))
        assert(
            found.forall(_.message.contains("""Column "age" must appear in `groupBy`""")),
            found.map(_.message).mkString("\n")
        )
        assert(found.forall(!_.message.contains("Method `")), found.map(_.message).mkString("\n"))

    test("invalid expression clause rules report semantic errors"):
        val found = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.statement.query.*
import sqala.static.dsl.statement.dml.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String, age: Int, score: Option[Long] = None)
case class Post(id: Int, userId: Int, title: String)
def q1 = QueryCompiler.compile(from[User].filter(u => count() > 1))
def q2 = QueryCompiler.compile(from[User].filter(u => count().over() > 1))
def q3 = QueryCompiler.compile(from[User].filterIf(true)(u => count() > 1))
def q4 = QueryCompiler.compile(from[User].sortBy(u => count()))
def q5 = QueryCompiler.compile(from[User].sortBy(u => 1))
def q6 = QueryCompiler.compile(from[User].groupBy(u => 1).map(u => count()))
def q7 = QueryCompiler.compile(from[User].map(u => (u.id, count())))
def q8 = QueryCompiler.compile(from[User].map(u => count(count().over())))
def q9 = QueryCompiler.compile(from[User].map(u => count().over().over()))
def q10 = QueryCompiler.compile(from[User].map(u => count().over(partitionBy(count().over()))))
def q11 = QueryCompiler.compile(from[User].map(u => rank()))
def q12 = QueryCompiler.compile(from[User].map(u => u.age.filter(true)))
def q13 = QueryCompiler.compile(from[User].map(u => sum(u.age).filter(count() > 1)))
def q14 = QueryCompiler.compile(from[User].map(u => sum(u.age).filter(count().over() > 1)))
def q15 = QueryCompiler.compile(from[User].map(u => count(count())))
"""
        )
        assertMessages(
            found,
            List(
                "Aggregate functions are not allowed in `filter`",
                "Window functions are not allowed in `filter`",
                "Aggregate functions are not allowed in `filterIf`",
                "Aggregate functions are not allowed in `sortBy`",
                "Scalar values are not allowed in `sortBy`",
                "Scalar values are not allowed in `groupBy`",
                "Aggregate function calls cannot be nested",
                "Aggregate function calls cannot contain window function calls",
                "`over` specified, but this expression is not a window function or an aggregate function",
                "Window function calls cannot be nested",
                "Window function requires an `over` call",
                "`filter` specified, but this expression is not an aggregate function"
            )
        )

    test("invalid window frame structure errors"):
        val found = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String, age: Int, score: Option[Long] = None)
def q1 = QueryCompiler.compile(from[User].map(u => count().over(sortBy(u.id).rowsBetween(currentRow, unboundedPreceding))))
def q2 = QueryCompiler.compile(from[User].map(u => count().over(sortBy(u.id).rowsBetween(unboundedFollowing, currentRow))))
def q3 = QueryCompiler.compile(from[User].map(u => count().over(sortBy(u.id).rowsBetween(unboundedPreceding, unboundedPreceding))))
def q4 = QueryCompiler.compile(from[User].map(u => count().over(sortBy(u.id).rows(-1.preceding))))
def q5 = QueryCompiler.compile(from[User].map(u => count().over(sortBy(u.id).rows(u.id.preceding))))
def q6 = QueryCompiler.compile(from[User].map(u => count().over(sortBy(u.id).range(1.preceding))))
def q7 = QueryCompiler.compile(from[User].map(u => count().over(sortBy(u.id, u.age).range(1.preceding))))
def q8 = QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).groups(currentRow))))
def q9 = QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).rows(currentRow).rows(currentRow))))
def q10 = QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).excludeCurrentRow)))
def q11 = QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).excludeCurrentRow.excludeTies)))
"""
        )
        assertMessages(
            found,
            List(
                "Frame starting from `currentRow` cannot end at `unboundedPreceding`",
                "Frame starting from `unboundedFollowing` cannot end at `currentRow`",
                "A frame cannot end at `unboundedPreceding`",
                "`preceding` and `following` offsets must not be negative",
                "Argument must not contain variables",
                "Frame bound type is incompatible with the `sortBy` expression",
                "`groups`/`groupsBetween` require at least one `sortBy` column",
                "`rows`, `range`, or `groups` can only be specified once",
                "`excludeCurrentRow`, `excludeTies`, and `excludeGroup` require `rows`, `range`, or `groups`",
                "`excludeCurrentRow`, `excludeTies`, or `excludeGroup` can only be specified once"
            )
        )

    test("constant division by zero and out-of-range percentiles are rejected"):
        val valid = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String, age: Int)
def q1 = QueryCompiler.compile(from[User].map(u => 1 / 1))
def q2 = QueryCompiler.compile(from[User].map(u => percentileCont(0.0, u.age.asc)))
def q3 = QueryCompiler.compile(from[User].map(u => percentileDisc(1.0, u.age.asc)))
"""
        )
        assertEquals(valid.map(_.message), Nil)

        val invalid = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String, age: Int)
def q1 = QueryCompiler.compile(from[User].map(u => 1 / 0))
def q2 = QueryCompiler.compile(from[User].map(u => 1L / 0L))
def q3 = QueryCompiler.compile(from[User].map(u => 1.0 / 0.0))
def q4 = QueryCompiler.compile(from[User].map(u => 1.0f / 0.0f))
def q5 = QueryCompiler.compile(from[User].map(u => 1 / Some(0)))
def q6 = QueryCompiler.compile(from[User].map(u => 1L / Option(0L)))
def q7 = QueryCompiler.compile(from[User].map(u => 1.0 / Some(0.0)))
def q8 = QueryCompiler.compile(from[User].map(u => 1.0 / Option(0.0)))
def q9 = QueryCompiler.compile(from[User].map(u => u.age / 0))
def q10 = QueryCompiler.compile(from[User].map(u => u.age + 1 / 0))
def p1 = QueryCompiler.compile(from[User].map(u => percentileCont(-0.1, u.age.asc)))
def p2 = QueryCompiler.compile(from[User].map(u => percentileDisc(1.1, u.age.asc)))
def p3 = QueryCompiler.compile(from[User].map(u => percentileCont(Some(-0.5), u.age.asc)))
def p4 = QueryCompiler.compile(from[User].map(u => percentileDisc(Option(2), u.age.asc)))
"""
        )
        assertEquals(invalid.length, 14, invalid.map(_.message))
        assertMessages(
            invalid,
            List.fill(10)("Division by zero") ++
                List.fill(4)("Percentile value must be between 0 and 1")
        )

    test("subquery expressions require asExpr and type errors use annotations"):
        val found = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String)
case class Post(id: Int, userId: Int)
def q1 = QueryCompiler.compile(from[User].map(u => from[Post].map(p => p.id)))
def q2 = QueryCompiler.compile(from[User].filter(u => u.id > from[Post].map(p => p.userId)))
"""
        )
        assertMessages(
            found,
            List(
                "Query values must be converted to expressions with `asExpr` for `map`",
                "Cannot compare types Int and sqala.static.dsl.statement.query.SelectQuery[Int]"
            )
        )

    test("invalid subquery size and shape errors"):
        val found = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String, age: Int, score: Option[Long] = None)
case class Post(id: Int, userId: Int, title: String)
def q1 = QueryCompiler.compile(from[User].map(u => from[Post].map(p => p.id).asExpr))
def q2 = QueryCompiler.compile(from[User].map(u => from[Post].map(p => (p.id, p.userId)).take(1).asExpr))
def q3 = QueryCompiler.compile(from[User].filter(u => u.id.in((1, u.age, from[Post].map(p => p.userId).asExpr))))
def q4 = QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => from[Post].map(p => count(u.name)).asExpr))
def q5 = QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => from[Post].filter(p => p.title === u.name).map(p => count()).asExpr))
def q6 = QueryCompiler.compile(from[User].map(u => from[Post].map(p => p.id).asExpr))
def q7 = QueryCompiler.compile(from[User].map(u => from[Post].map(p => count(u.id)).take(2).asExpr))
def q8 = QueryCompiler.compile(from[User].map(u => from[Post].map(p => count(u.id)).asExpr))
def q9 = QueryCompiler.compile(from[User].groupBySets(u => groupingSets(u.id)).map(u => u.?.name))
"""
        )
        assertMessages(
            found,
            List(
                "More than one row returned by a subquery used as an expression",
                "cannot be converted to a SQL value for `map`",
                "Aggregate functions cannot reference ungrouped columns from an outer query",
                "Ungrouped column references are not allowed in `filter`",
                """Column "name" must appear in `groupBy`"""
            )
        )

    test("invalid lock, limit and DML errors"):
        val found = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.statement.query.*
import sqala.static.dsl.statement.dml.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String, age: Int, score: Option[Long] = None)
def q1 = QueryCompiler.compile(from[User].mapDistinct(u => u.name).forUpdate)
def q2 = QueryCompiler.compile(from[User].map(u => count()).forUpdate)
def q3 = QueryCompiler.compile(from[User].map(u => count().over()).forUpdate)
def q4 = QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => (u.age, count())).forUpdate)
def q5 = QueryCompiler.compile(from[User].take(-1))
def q6 = QueryCompiler.compile(from[User].drop(-1))
def q7 = QueryCompiler.compile(from[User].takeWithTies(1))
def q8 = QueryCompiler.compile(from[User].sortBy(u => u.id).takeWithTies(-1))
def q9 = QueryCompiler.compile(insert[User](u => (u.id, u.id)).values(Seq((1, 2))))
def q10 = QueryCompiler.compile(update[User].set(u => (u.id := 1, u.id := 2)))
def q11 = QueryCompiler.compile(update[User].set(u => u.id := 1).set(u => u.id := 2))
def q12 = QueryCompiler.compile(update[User].where(u => u.age > count()))
def q13 = QueryCompiler.compile(delete[User].where(u => count().over() > 1))
def q14 = QueryCompiler.compile(update[User].set(u => u.score := Some(count())))
def q15 = QueryCompiler.compile(update[User].set(u => u.score := from[User].map(x => x.score).asExpr))
def q16 = QueryCompiler.compile(from[User].forUpdate.forShare)
def q17 = QueryCompiler.compile(from[User].map(u => from[User].map(x => x.id).sortBy(x => x.id).takeWithTies(1).asExpr))
"""
        )
        assertMessages(
            found,
            List(
                "Locking is not allowed with `mapDistinct`",
                "Locking is not allowed with aggregate functions",
                "Locking is not allowed with window functions",
                "Locking is not allowed with `groupBy` or `having`",
                "`take` must not be negative",
                "`drop` must not be negative",
                "`takeWithTies` requires `sortBy` on the same query",
                """Column "id" is specified more than once""",
                "Aggregate functions are not allowed in `where`",
                "Window functions are not allowed in `where`",
                "Aggregate functions are not allowed in `set`",
                "More than one row returned by a subquery used as an expression",
                "Locking can only be specified once"
            )
        )

    test("error positions and source snippets are included"):
        val found = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String)
def q = QueryCompiler.compile(
    from[User]
        .groupBy(u => u.id)
        .map(u => u.name)
)
"""
        )
        assert(found.nonEmpty)
        val message = found.head.message
        assert(!message.contains("Method `"), message)
        assert(message.contains("Column \"name\""), message)
        assert(message.contains("function (near `u.name`)"), message)
        assert(!message.contains("  at "), message)
        assert(!message.contains("  > "), message)

    test("projection conversion diagnostics point at the projection expression"):
        val found = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String)
case class Post(id: Int, title: String)
def q = QueryCompiler.compile(
    from[User].map(u => from[Post].map(p => (p.id, p.title)).take(1).asExpr)
)
"""
        )
        assert(found.nonEmpty)
        val message = found.head.message
        assert(message.contains("cannot be converted to a SQL value for `map`"), message)
        assert(message.contains("from[Post].map(p => (p.id, p.title)).take(1).asExpr"), message)

    test("outer aggregate references and sortBy participate in cardinality diagnostics"):
        val valid = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.statement.query.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String, age: Int, score: Option[Long] = None)
case class Post(id: Int, userId: Int, title: String)
def q1 = QueryCompiler.compile(from[User].groupBy(u => u.id).map(u => count()).sortBy(c => from[Post].map(p => c).take(1).asExpr))
def q2 = QueryCompiler.compile(from[User].groupBy(u => u.id).map(u => count()).sortBy(c => from[Post].map(p => c + count()).asExpr))
def q3 = QueryCompiler.compile(from[User].map(u => from[Post].map(p => count(u.id)).sortBy(_ => count()).asExpr))
def q4 = QueryCompiler.compile(from[User].map(u => from[Post].map(p => count(u.id)).sortBy(_ => count()).sortBy(_ => count()).asExpr))
def q5 = QueryCompiler.compile(from[User].map(u => from[Post].map(p => count()).sortByIf(true)(_ => count()).asExpr))
"""
        )
        assertEquals(valid.map(_.message), Nil)

        val invalid = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.statement.query.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String, age: Int, score: Option[Long] = None)
case class Post(id: Int, userId: Int, title: String)
def q1 = QueryCompiler.compile(from[User].groupBy(u => u.id).map(u => count()).sortBy(c => from[Post].map(p => c).asExpr))
def q2 = QueryCompiler.compile(from[User].groupBy(u => u.id).map(u => count()).sortBy(c => from[Post].map(p => c + p.id).asExpr))
def q3 = QueryCompiler.compile(from[User].map(u => from[Post].map(p => count(u.id)).asExpr))
def q4 = QueryCompiler.compile(from[User].map(u => from[Post].map(p => count(u.id)).sortByIf(true)(_ => count()).asExpr))
def q5(flag: Boolean) = QueryCompiler.compile(from[User].map(u => from[Post].map(p => count(u.id)).sortByIf(flag)(_ => count()).asExpr))
def q6 = QueryCompiler.compile(from[User].map(u => from[Post].map(p => sum(u.age)).asExpr))
def q7 = QueryCompiler.compile(from[User].map(u => from[Post].map(p => sum(u.age + 1)).asExpr))
def q8 = QueryCompiler.compile(from[User].groupBy(u => u.id).having(u => u.id > from[User].map(uu => sum(u.id)).asExpr).map(u => 1))
def q9 = QueryCompiler.compile(from[User].filter(u => u.id === from[Post].map(p => p.userId).asExpr))
def q10 = QueryCompiler.compile(from[User].filter(u => u.id == from[Post].map(p => p.userId).asExpr))
"""
        )
        assertMessages(
            invalid,
            List.fill(10)("More than one row returned by a subquery used as an expression")
        )

    test("mapDistinct and set query sort rules"):
        val found = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.statement.query.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String)
case class Post(id: Int, userId: Int)
def q1 = QueryCompiler.compile(from[User].mapDistinct(u => (id = u.id, name = u.name)).sortBy(s => s.id.desc))
def q2 = QueryCompiler.compile(from[User].mapDistinct(u => (id = u.id, name = u.name)).sortBy(s => s.id + 1))
def q3 = QueryCompiler.compile(from[User].mapDistinct(u => (id = u.id, name = u.name)).sortBy(s => 1))
def q4 = QueryCompiler.compile(from[User].map(u => u.id).union(from[Post].map(p => p.id)).sortBy(x => x.desc))
def q5 = QueryCompiler.compile(from[User].map(u => u.id).union(from[Post].map(p => p.id)).sortBy(x => x + 1))
"""
        )
        assertMessages(
            found,
            List(
                "For `mapDistinct`, `sortBy` expressions must appear in `map`",
                "Only current level columns can be used in `sortBy` of a set query"
            )
        )

    test("whole-row grouped projection reports the parent row in near"):
        val found = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String, age: Int)
def q = QueryCompiler.compile(from[User].groupBy(u => (u.id, u.name)).map(u => u))
"""
        )
        assert(found.nonEmpty)
        val message = found.head.message
        assert(
            message.contains(
                """Column "age" must appear in `groupBy` or be used in an aggregate function (near `u`)."""
            ),
            message
        )

    test("inline definition errors include the expanded source snippet"):
        val found = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.statement.query.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String)
inline def badName(u: User): String = u.name
def q = QueryCompiler.compile(from[User].groupBy(u => u.id).map(u => badName(u)))
"""
        )
        assert(found.nonEmpty)
        val message = found.head.message
        assert(!message.contains("Method `"), message)
        assert(message.contains("Column \"name\""), message)
        assert(message.contains("function (near `u.name`)"), message)

    test("multidimensional grouping rejects outer query column references"):
        val found = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.statement.query.*
import sqala.static.dsl.statement.dml.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String, age: Int, score: Option[Long] = None)
case class Post(id: Int, userId: Int, title: String)
def q1 = QueryCompiler.compile(from[User].map(u => from[Post].groupBySets(p => groupingSets(p.userId, u.id)).map(_ => count()).take(1).asExpr))
def q2 = QueryCompiler.compile(from[User].map(u => from[Post].groupBySets(p => cube(p.userId, u.id)).map(_ => count()).take(1).asExpr))
def q3 = QueryCompiler.compile(from[User].map(u => from[Post].groupBySets(p => rollup(p.userId, u.id)).map(_ => count()).take(1).asExpr))
"""
        )
        assertEquals(found.size, 3, found.map(_.message).mkString("\n---\n"))
        found.foreach: error =>
            assert(
                error.message.contains("Outer query column references are not allowed in `groupBySets`"),
                error.message
            )
            assert(!error.message.contains("Method `"), error.message)

    test("ported semantic subquery and grouping rules compile"):
        val found = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.statement.query.*
import sqala.static.dsl.statement.dml.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String, age: Int, score: Option[Long] = None)
case class Post(id: Int, userId: Int, title: String)
def q3 = QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => Some(u.age)))
def q4 = QueryCompiler.compile(from[User].groupBy(u => u.age).sortBy(u => count().over()).map(u => count()))
def q5 = QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => from[Post].map(p => count(u.age)).take(1).asExpr))
def q6 = QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => from[Post].map(p => count()).take(1).asExpr))
def q7 = QueryCompiler.compile(from[User].groupBy(u => (u.id, u.age)).map(u => (grouping(u.id), grouping(u.age), count())))
def q8(flag: Boolean) = QueryCompiler.compile((if flag then from[User].groupBy(u => u.id) else from[User].groupBy(u => u.id)).map(u => (u.id, count())))
def q9(flag: Boolean) = QueryCompiler.compile((if flag then from[User].filter(u => u.id === 1) else from[User].filter(u => u.id === 2)).map(u => u.id))
def q10 = QueryCompiler.compile(from[User].map(u => u.id === from[Post].map(p => p.userId).take(1).asExpr))
def q11 = QueryCompiler.compile(from[User].groupBy(u => (u.id, u.age)).having(u => (u.id, u.age) === from[Post].map(p => (count(u.id), count(p.id))).asExpr).map(u => (u.id, u.age)))
def q12 = QueryCompiler.compile(from(from[User].map(u => (id = u.id, name = u.name))).map(s => s))
def q14 = QueryCompiler.compile(from[User].groupBy(u => u).map(u => u))
"""
        )
        assertEquals(found.map(_.message), Nil)

    test("ported semantic invalid expressions and clauses"):
        val found = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.statement.query.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String, age: Int, score: Option[Long] = None)
case class Post(id: Int, userId: Int, title: String)
def q1 = QueryCompiler.compile(from[User].groupBy(u => count()).map(u => count()))
def q2 = QueryCompiler.compile(from[User].groupBy(u => count().over()).map(u => count()))
def q3 = QueryCompiler.compile(from[User].join[Post].on((u, p) => count() > 0))
def q4 = QueryCompiler.compile(from[User].join[Post].on((u, p) => count().over() > 0))
def q5 = QueryCompiler.compile(from[User].map(u => count().over(sortBy(u.id).rows(1.following))))
def q6 = QueryCompiler.compile(from[User].map(u => count().over(sortBy(u.id).range(unboundedFollowing))))
def q7 = QueryCompiler.compile(from[User].map(u => count().over(sortBy(u.id).rowsBetween(1.preceding, unboundedPreceding))))
def q8 = QueryCompiler.compile(from[User].map(u => count().over(sortBy(u.id).rowsBetween(currentRow, count().following))))
def q9 = QueryCompiler.compile(from[User].map(u => count().over(partitionBy(u.id).rowsBetween(currentRow, count().over().following))))
def q10 = QueryCompiler.compile(from[User].map(u => u.id).sortBy(x => 1))
def q11 = QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => from[Post].map(p => count(u.name)).take(1).asExpr))
"""
        )
        assertMessages(
            found,
            List(
                "Aggregate functions are not allowed in `groupBy`",
                "Window functions are not allowed in `groupBy`",
                "Aggregate functions are not allowed in `on`",
                "Window functions are not allowed in `on`",
                "Frame starting from `following` cannot end at `currentRow`",
                "Frame starting from `preceding` cannot end at `unboundedPreceding`",
                "Argument must not contain variables",
                "Scalar values are not allowed in `sortBy`",
                "Aggregate functions cannot reference ungrouped columns from an outer query"
            )
        )

    test("grouped subqueries allow correlated outer columns with level-aware checks"):
        val valid = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.statement.query.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String, age: Int, score: Option[Long] = None)
case class Post(id: Int, userId: Int, title: String)
def q1 = QueryCompiler.compile(from[User].map(u => from[Post].groupBy(p => p.userId).map(p => count() + u.age).take(1).asExpr))
def q2 = QueryCompiler.compile(from[User].map(u => from[Post].groupBy(p => p.userId).having(p => count() > u.age).map(p => count()).take(1).asExpr))
def q3 = QueryCompiler.compile(from[User].map(u => from[Post].groupBy(p => p.userId).sortBy(p => u.age).map(p => count()).take(1).asExpr))
def q4 = QueryCompiler.compile(from[User].map(u => from[Post].map(p => count() + u.age).take(1).asExpr))
"""
        )
        assertEquals(valid.map(_.message), Nil)

        val invalid = typeCheckErrors(
            """import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.statement.query.*
import sqala.static.compiler.QueryCompiler
case class User(id: Int, name: String, age: Int, score: Option[Long] = None)
case class Post(id: Int, userId: Int, title: String)
def q1 = QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => from[Post].groupBy(p => p.userId).map(p => count() + u.name).take(1).asExpr))
def q2 = QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => from[Post].groupBy(p => p.userId).having(p => count() > 1 && u.name === "x").map(p => count()).take(1).asExpr))
def q3 = QueryCompiler.compile(from[User].groupBy(u => u.age).map(u => from[Post].groupBy(p => p.userId).sortBy(p => u.name).map(p => count()).take(1).asExpr))
def q4 = QueryCompiler.compile(from[User].map(u => from[Post].groupBy(p => p.userId).map(p => count() + p.title).take(1).asExpr))
"""
        )
        assertEquals(invalid.size, 4, invalid.map(_.message).mkString("\n---\n"))
        assertMessages(
            invalid,
            List(
                """Column "name" must appear in `groupBy` or be used in an aggregate function""",
                """Column "title" must appear in `groupBy` or be used in an aggregate function"""
            )
        )
        assertEquals(invalid.count(_.message.contains("(near `u.name`)")), 3, invalid.map(_.message))
        assertEquals(invalid.count(_.message.contains("(near `p.title`)")), 1, invalid.map(_.message))