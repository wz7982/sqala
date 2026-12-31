package sqala.static.dsl

import sqala.ast.expr.{
    SqlJsonOutputFormat,
    SqlJsonQueryEmptyBehavior,
    SqlJsonQueryErrorBehavior,
    SqlJsonQueryQuotesBehavior,
    SqlJsonQueryWrapperBehavior
}
import sqala.metadata.AsSqlExpr
import sqala.static.dsl.table.*

import scala.NamedTuple.NamedTuple
import scala.annotation.compileTimeOnly

/**
 * Creates a JSON table. Maps to `JSON_TABLE`.
 *
 * {{{
 * from(
 *     jsonTable("{}", "$", columns((a = pathColumn[Int]("$.a"))))
 * ).map(t => t.a)
 * }}}
 */
@compileTimeOnly("Method `jsonTable` can only be used at compile time.")
def jsonTable[E, N <: Tuple, V <: Tuple, PK, ER](
    expr: E,
    path: String,
    columns: JsonColumns[N, V],
    passing: PK = EmptyTuple,
    onError: ER = JsonOnError.Unset,
    pathAlias: String = ""
)(using AsSqlExpr[E]): JsonTableSource[JsonTableRow[N, V]] =
    throw new CompileTimeOnlyError("jsonTable")

/**
 * Creates a column list for `jsonTable`. Maps to `COLUMNS(...)`.
 *
 * {{{
 * columns((a = pathColumn[Int]("$.a"), b = existsColumn("$.b")))
 * }}}
 */
@compileTimeOnly("Method `columns` can only be used at compile time.")
def columns[N <: Tuple, V <: Tuple](
    c: NamedTuple[N, V]
): JsonColumns[N, V] =
    throw new CompileTimeOnlyError("columns")

/**
 * Creates an ordinality column for `jsonTable`. Maps to `FOR ORDINALITY`.
 *
 * {{{
 * columns((o = ordinalColumn, a = pathColumn[Int]("$.a")))
 * }}}
 */
@compileTimeOnly("Method `ordinalColumn` can only be used at compile time.")
def ordinalColumn: JsonOrdinalColumn =
    throw new CompileTimeOnlyError("ordinalColumn")

/**
 * Creates a path column definition for `jsonTable`. Maps to
 * `type PATH "$.path"`.
 *
 * {{{
 * columns((a = pathColumn[String]("$.a", onEmpty = nullOnEmpty)))
 * }}}
 */
@compileTimeOnly("Method `pathColumn` can only be used at compile time.")
def pathColumn[T: AsSqlExpr](
    path: String,
    format: Option[SqlJsonOutputFormat] = None,
    wrapper: Option[SqlJsonQueryWrapperBehavior] = None,
    quotes: Option[SqlJsonQueryQuotesBehavior] = None,
    onEmpty: JsonOnEmpty = JsonOnEmpty.Unset,
    onError: JsonOnError = JsonOnError.Unset
): JsonPathColumn[T] =
    throw new CompileTimeOnlyError("pathColumn")

/**
 * Creates an existence check column for `jsonTable`. Maps to
 * `BOOLEAN EXISTS PATH "$.path"`.
 *
 * {{{
 * columns((b = existsColumn("$.b", onError = falseOnError)))
 * }}}
 */
@compileTimeOnly("Method `existsColumn` can only be used at compile time.")
def existsColumn(
    path: String,
    onError: JsonOnError = JsonOnError.Unset
): JsonExistsColumn =
    throw new CompileTimeOnlyError("existsColumn")

/**
 * Defines nested columns at a JSON path for `jsonTable`. Maps to
 * `NESTED PATH "$.path" COLUMNS(...)`.
 *
 * {{{
 * columns((n = nestedColumns("$.obj")((b = pathColumn[String]("$.b")))))
 * }}}
 */
@compileTimeOnly("Method `nestedColumns` can only be used at compile time.")
def nestedColumns[N <: Tuple, V <: Tuple](
    path: String
)(
    c: NamedTuple[N, V]
): JsonNestedColumns[N, V] =
    throw new CompileTimeOnlyError("nestedColumns")

/**
 * Defines nested columns at a JSON path with a path alias for
 * `jsonTable`. Maps to `NESTED PATH "$.path" AS alias COLUMNS(...)`.
 *
 * {{{
 * columns((n = nestedColumns("$.obj", "obj")((b = pathColumn[String]("$.b")))))
 * }}}
 */
@compileTimeOnly("Method `nestedColumns` can only be used at compile time.")
def nestedColumns[N <: Tuple, V <: Tuple](
    path: String,
    pathAlias: String
)(
    c: NamedTuple[N, V]
): JsonNestedColumns[N, V] =
    throw new CompileTimeOnlyError("nestedColumns")