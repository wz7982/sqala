package sqala.static.dsl

import sqala.metadata.{AsSqlExpr, Interval, SqlBoolean}
import sqala.static.dsl.statement.dml.{Delete, Insert, Update, UpdatePair}
import sqala.static.dsl.statement.query.*
import sqala.static.dsl.table.{AsTable, Nullable, Table, WithItem}

import scala.annotation.compileTimeOnly
import scala.util.NotGiven

/**
 * Starts a `SELECT` query from an entity type.
 *
 * {{{
 * from[User].filter(u => u.id == 1).map(u => u.name)
 * }}}
 */
@compileTimeOnly("Method `from` can only be used at compile time.")
def from[T](using NotGiven[T <:< Tuple]): TableQuery[T] =
    throw new CompileTimeOnlyError("from")

/**
 * Starts a `SELECT` query from a table source.
 *
 * {{{
 * from(tableRef[User]).map(u => u.name)
 * }}}
 */
@compileTimeOnly("Method `from` can only be used at compile time.")
def from[T](source: T)(using table: AsTable[T]): TableQuery[table.R] =
    throw new CompileTimeOnlyError("from")

/**
 * References an entity table as a table source.
 *
 * {{{
 * from(tableRef[User]).filter(u => u.id == 1)
 * }}}
 */
@compileTimeOnly("Method `tableRef` can only be used at compile time.")
def tableRef[T](using NotGiven[T <:< Tuple]): Table[T] =
    throw new CompileTimeOnlyError("tableRef")

/**
 * Starts an `INSERT` statement builder.
 *
 * {{{
 * insert[User](u => (u.id, u.name)).values(Seq((1, "Alice")))
 * }}}
 */
@compileTimeOnly("Method `insert` can only be used at compile time.")
def insert[T <: Product]: Insert[T] =
    throw new CompileTimeOnlyError("insert")

/**
 * Starts an `UPDATE` statement builder.
 *
 * {{{
 * update[User].set(u => u.name := "Alice").where(u => u.id == 1)
 * }}}
 */
@compileTimeOnly("Method `update` can only be used at compile time.")
def update[T <: Product]: Update[T] =
    throw new CompileTimeOnlyError("update")

/**
 * Starts a `DELETE` statement builder.
 *
 * {{{
 * delete[User].where(u => u.id == 1)
 * }}}
 */
@compileTimeOnly("Method `delete` can only be used at compile time.")
def delete[T <: Product]: Delete[T] =
    throw new CompileTimeOnlyError("delete")

/**
 * Starts a non-recursive `WITH` query builder from the first query.
 *
 * {{{
 * withQuery(from[User]).query(q => from(q).map(r => r.name))
 * }}}
 */
@compileTimeOnly("Method `withQuery` can only be used at compile time.")
def withQuery[T](query: Query[T])(using NotGiven[T <:< Tuple]): WithBuilder[WithItem[T]] =
    throw new CompileTimeOnlyError("withQuery")

/**
 * Allows equality comparison for types accepted by [[CanCompare]].
 *
 * {{{
 * Option(1) == 1
 * }}}
 */
@compileTimeOnly("`CanEqual` from sqala can only be used inside a static query at compile time.")
given canEqual[A, B](using CanCompare[A, B]): CanEqual[A, B] =
    CanEqual.derived

extension [T](x: Option[T])
    /**
     * Lifts the nullable side of an outer join into a selectable view whose
     * field access produces optional values and flattens nested `Option`
     * fields.
     *
     * {{{
     * from[User]
     *     .leftJoin[Post].on((u, p) => u.id == p.?.userId)
     *     .map((u, p) => (u.name, p.?.title))
     * }}}
     */
    @compileTimeOnly("Method `?` can only be used at compile time.")
    def ? : Nullable[T] =
        throw new CompileTimeOnlyError("?")

extension [A](value: A)(using AsSqlExpr[A])
    /**
     * Casts the value to a target type.
     *
     * {{{
     * from[User].map(u => u.id.as[String])
     * }}}
     */
    @compileTimeOnly("Method `as` can only be used at compile time.")
    def as[R](using Cast[A, R]): Option[R] =
        throw new CompileTimeOnlyError("as")

    /**
     * Lifts the value as an inlined SQL expression.
     *
     * {{{
     * from[User].groupBy(u => (u.age + 1).asInlinedExpr).map(u => (u.age + 1).asInlinedExpr)
     * }}}
     */
    @compileTimeOnly("Method `asInlinedExpr` can only be used at compile time.")
    def asInlinedExpr: A =
        throw new CompileTimeOnlyError("asInlinedExpr")

    /**
     * Assigns a value to a column in an `UPDATE` statement.
     *
     * {{{
     * update[User].set(u => u.name := "Alice")
     * }}}
     */
    @compileTimeOnly("Method `:=` can only be used at compile time.")
    def :=(that: A): UpdatePair =
        throw new CompileTimeOnlyError(":=")

    /**
     * Adds a `FILTER (WHERE ...)` clause to an aggregate function.
     *
     * {{{
     * from[Post].map(p => sum(p.likeCount).filter(p.viewCount > 0))
     * }}}
     */
    @compileTimeOnly("Method `filter` can only be used at compile time.")
    def filter[F](condition: F)(using SqlBoolean[F]): A =
        throw new CompileTimeOnlyError("filter")

/**
 * Partitions rows for a window function.
 *
 * {{{
 * from[Post].map(p => rowNumber().over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@compileTimeOnly("Method `partitionBy` can only be used at compile time.")
def partitionBy[T](value: T): OverSpec[Nothing] =
    throw new CompileTimeOnlyError("partitionBy")

/**
 * Sorts rows for a window function.
 *
 * {{{
 * from[Post].map(p => rank().over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@compileTimeOnly("Method `sortBy` can only be used at compile time.")
def sortBy[T](value: T): OverSpec[T] =
    throw new CompileTimeOnlyError("sortBy")

/**
 * References `UNBOUNDED PRECEDING` in a window frame.
 *
 * {{{
 * from[Post].map(p => sum(p.likeCount).over(partitionBy(p.channelId).sortBy(p.id).rowsBetween(unboundedPreceding, currentRow)))
 * }}}
 */
@compileTimeOnly("Method `unboundedPreceding` can only be used at compile time.")
def unboundedPreceding: FrameBound[Nothing] =
    throw new CompileTimeOnlyError("unboundedPreceding")

/**
 * References `CURRENT ROW` in a window frame.
 *
 * {{{
 * from[Post].map(p => sum(p.likeCount).over(partitionBy(p.channelId).sortBy(p.id).rowsBetween(unboundedPreceding, currentRow)))
 * }}}
 */
@compileTimeOnly("Method `currentRow` can only be used at compile time.")
def currentRow: FrameBound[Nothing] =
    throw new CompileTimeOnlyError("currentRow")

/**
 * References `UNBOUNDED FOLLOWING` in a window frame.
 *
 * {{{
 * from[Post].map(p => sum(p.likeCount).over(partitionBy(p.channelId).sortBy(p.id).rowsBetween(currentRow, unboundedFollowing)))
 * }}}
 */
@compileTimeOnly("Method `unboundedFollowing` can only be used at compile time.")
def unboundedFollowing: FrameBound[Nothing] =
    throw new CompileTimeOnlyError("unboundedFollowing")

extension [T](value: T)
    /**
     * References `n PRECEDING` in a window frame.
     *
     * {{{
     * from[Post].map(p => sum(p.likeCount).over(partitionBy(p.channelId).sortBy(p.id).rangeBetween(1.preceding, currentRow)))
     * }}}
     */
    @compileTimeOnly("Method `preceding` can only be used at compile time.")
    def preceding: FrameBound[T] =
        throw new CompileTimeOnlyError("preceding")

    /**
     * References `n FOLLOWING` in a window frame.
     *
     * {{{
     * from[Post].map(p => sum(p.likeCount).over(partitionBy(p.channelId).sortBy(p.id).rangeBetween(currentRow, 1.following)))
     * }}}
     */
    @compileTimeOnly("Method `following` can only be used at compile time.")
    def following: FrameBound[T] =
        throw new CompileTimeOnlyError("following")

    /**
     * Applies an empty window specification.
     *
     * {{{
     * from[Post].map(p => count().over())
     * }}}
     */
    @compileTimeOnly("Method `over` can only be used at compile time.")
    def over(): T =
        throw new CompileTimeOnlyError("over")

    /**
     * Applies a window specification.
     *
     * {{{
     * from[Post].map(p => count().over(partitionBy(p.channelId)))
     * }}}
     */
    @compileTimeOnly("Method `over` can only be used at compile time.")
    def over(spec: OverSpec[?]): T =
        throw new CompileTimeOnlyError("over")

/**
 * Returns whether an expression belongs to the current grouping set.
 *
 * {{{
 * from[User].groupBySets(u => cube(u.id)).map(u => (u.?.id, grouping(u.id)))
 * }}}
 */
@compileTimeOnly("Method `grouping` can only be used at compile time.")
def grouping[T](value: T): Int =
    throw new CompileTimeOnlyError("grouping")

/**
 * Creates a `CUBE` grouping specification.
 *
 * {{{
 * from[User].groupBySets(u => cube(u.id, u.name)).map(_ => count())
 * }}}
 */
@compileTimeOnly("Method `cube` can only be used at compile time.")
def cube[T](value: T): Cube =
    throw new CompileTimeOnlyError("cube")

/**
 * Creates a `ROLLUP` grouping specification.
 *
 * {{{
 * from[User].groupBySets(u => rollup(u.id, u.name)).map(_ => count())
 * }}}
 */
@compileTimeOnly("Method `rollup` can only be used at compile time.")
def rollup[T](value: T): Rollup =
    throw new CompileTimeOnlyError("rollup")

/**
 * Creates a `GROUPING SETS` grouping specification.
 *
 * {{{
 * from[User].groupBySets(u => groupingSets((), u.id)).map(u => count())
 * }}}
 */
@compileTimeOnly("Method `groupingSets` can only be used at compile time.")
def groupingSets[T](value: T): GroupingSets =
    throw new CompileTimeOnlyError("groupingSets")

extension (value: Int)
    /**
     * Creates an interval of years.
     *
     * {{{
     * from[Event].map(e => e.start + 1.year)
     * }}}
     */
    @compileTimeOnly("Method `year` can only be used at compile time.")
    def year: Interval =
        throw new CompileTimeOnlyError("year")

    /**
     * Creates an interval of months.
     *
     * {{{
     * from[Event].map(e => e.start + 1.month)
     * }}}
     */
    @compileTimeOnly("Method `month` can only be used at compile time.")
    def month: Interval =
        throw new CompileTimeOnlyError("month")

    /**
     * Creates an interval of days.
     *
     * {{{
     * from[Event].map(e => e.start + 1.day)
     * }}}
     */
    @compileTimeOnly("Method `day` can only be used at compile time.")
    def day: Interval =
        throw new CompileTimeOnlyError("day")

    /**
     * Creates an interval of hours.
     *
     * {{{
     * from[Event].map(e => e.start + 1.hour)
     * }}}
     */
    @compileTimeOnly("Method `hour` can only be used at compile time.")
    def hour: Interval =
        throw new CompileTimeOnlyError("hour")

    /**
     * Creates an interval of minutes.
     *
     * {{{
     * from[Event].map(e => e.start + 1.minute)
     * }}}
     */
    @compileTimeOnly("Method `minute` can only be used at compile time.")
    def minute: Interval =
        throw new CompileTimeOnlyError("minute")

    /**
     * Creates an interval of seconds.
     *
     * {{{
     * from[Event].map(e => e.start + 1.second)
     * }}}
     */
    @compileTimeOnly("Method `second` can only be used at compile time.")
    def second: Interval =
        throw new CompileTimeOnlyError("second")

extension [T: ExtractDate](value: T)
    /**
     * Extracts the year from a date/time expression.
     *
     * {{{
     * from[Event].map(e => e.start.year)
     * }}}
     */
    @compileTimeOnly("Method `year` can only be used at compile time.")
    def year: Option[BigDecimal] =
        throw new CompileTimeOnlyError("year")

    /**
     * Extracts the month from a date/time expression.
     *
     * {{{
     * from[Event].map(e => e.start.month)
     * }}}
     */
    @compileTimeOnly("Method `month` can only be used at compile time.")
    def month: Option[BigDecimal] =
        throw new CompileTimeOnlyError("month")

    /**
     * Extracts the day from a date/time expression.
     *
     * {{{
     * from[Event].map(e => e.start.day)
     * }}}
     */
    @compileTimeOnly("Method `day` can only be used at compile time.")
    def day: Option[BigDecimal] =
        throw new CompileTimeOnlyError("day")

extension [T: ExtractTime](value: T)
    /**
     * Extracts the hour from a time/datetime expression.
     *
     * {{{
     * from[Event].map(e => e.finish.hour)
     * }}}
     */
    @compileTimeOnly("Method `hour` can only be used at compile time.")
    def hour: Option[BigDecimal] =
        throw new CompileTimeOnlyError("hour")

    /**
     * Extracts the minute from a time/datetime expression.
     *
     * {{{
     * from[Event].map(e => e.finish.minute)
     * }}}
     */
    @compileTimeOnly("Method `minute` can only be used at compile time.")
    def minute: Option[BigDecimal] =
        throw new CompileTimeOnlyError("minute")

    /**
     * Extracts the second from a time/datetime expression.
     *
     * {{{
     * from[Event].map(e => e.finish.second)
     * }}}
     */
    @compileTimeOnly("Method `second` can only be used at compile time.")
    def second: Option[BigDecimal] =
        throw new CompileTimeOnlyError("second")

extension (context: StringContext)
    /**
     * Creates a raw SQL expression from an interpolation.
     *
     * {{{
     * from[User].map(u => rawExpr"${u.age} + 1".as[Int])
     * }}}
     */
    @compileTimeOnly("Method `rawExpr` can only be used at compile time.")
    def rawExpr(args: Any*): RawExpr =
        throw new CompileTimeOnlyError("rawExpr")

/**
 * Tests whether a condition holds for any row of a subquery.
 *
 * {{{
 * from[Post].filter(p => p.viewCount > any(from(Post).map(x => x.viewCount)))
 * }}}
 */
@compileTimeOnly("Method `any` can only be used at compile time.")
def any[T](query: Query[T]): QuantifiedSubquery[T] =
    throw new CompileTimeOnlyError("any")

/**
 * Tests whether a condition holds for all rows of a subquery.
 *
 * {{{
 * from[Post].filter(p => p.viewCount > all(from(Post).map(x => x.viewCount)))
 * }}}
 */
@compileTimeOnly("Method `all` can only be used at compile time.")
def all[T](query: Query[T]): QuantifiedSubquery[T] =
    throw new CompileTimeOnlyError("all")

/**
 * Tests whether a subquery returns at least one row.
 *
 * {{{
 * from[Post].filter(p => exists(from[Comment].filter(c => c.postId == p.id)))
 * }}}
 */
@compileTimeOnly("Method `exists` can only be used at compile time.")
def exists[T](query: Query[T]): Boolean =
    throw new CompileTimeOnlyError("exists")

/**
 * Returns null if two expressions are equal, otherwise returns the first
 * expression. Maps to `NULLIF(value, test)`.
 *
 * {{{
 * from[NullableItem].map(n => nullIf(n.name, "x"))
 * }}}
 */
@compileTimeOnly("Method `nullIf` can only be used at compile time.")
def nullIf[A: AsSqlExpr, B: AsSqlExpr](value: A, test: B)(using
    result: Return[A, B]
): Wrap[result.R, Option] =
    throw new CompileTimeOnlyError("nullIf")

/**
 * Type-safe SQL `AND` aggregation of a mapped boolean condition.
 *
 * {{{
 * from[User].filter(u => allOf(List(1, 2))(i => u.id == i))
 * }}}
 */
@compileTimeOnly("Method `allOf` can only be used at compile time.")
def allOf[A, B: SqlBoolean](values: List[A])(f: A => B): B =
    throw new CompileTimeOnlyError("allOf")

/**
 * Type-safe SQL `OR` aggregation of a mapped boolean condition.
 *
 * {{{
 * from[User].filter(u => anyOf(List(1, 2))(i => u.id == i))
 * }}}
 */
@compileTimeOnly("Method `anyOf` can only be used at compile time.")
def anyOf[A, B: SqlBoolean](values: List[A])(f: A => B): B =
    throw new CompileTimeOnlyError("anyOf")