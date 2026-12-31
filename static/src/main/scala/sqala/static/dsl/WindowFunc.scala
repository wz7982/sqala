package sqala.static.dsl

import sqala.metadata.{AsSqlExpr, SqlNumber}

import scala.annotation.compileTimeOnly

/**
 * Returns the rank of each row with gaps. Maps to `RANK()`.
 * Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => rank().over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("RANK")
@compileTimeOnly("Method `rank` can only be used at compile time.")
def rank(): Long =
    throw new CompileTimeOnlyError("rank")

/**
 * Returns the rank of each row without gaps. Maps to
 * `DENSE_RANK()`. Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => denseRank().over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("DENSE_RANK")
@compileTimeOnly("Method `denseRank` can only be used at compile time.")
def denseRank(): Long =
    throw new CompileTimeOnlyError("denseRank")

/**
 * Returns the percentile rank of each row. Maps to `PERCENT_RANK()`.
 * Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => percentRank().over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("PERCENT_RANK")
@compileTimeOnly("Method `percentRank` can only be used at compile time.")
def percentRank(): BigDecimal =
    throw new CompileTimeOnlyError("percentRank")

/**
 * Returns the cumulative distribution of each row. Maps to
 * `CUME_DIST()`. Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => cumeDist().over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("CUME_DIST")
@compileTimeOnly("Method `cumeDist` can only be used at compile time.")
def cumeDist(): BigDecimal =
    throw new CompileTimeOnlyError("cumeDist")

/**
 * Returns the sequential row number. Maps to `ROW_NUMBER()`.
 * Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => rowNumber().over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("ROW_NUMBER")
@compileTimeOnly("Method `rowNumber` can only be used at compile time.")
def rowNumber(): Long =
    throw new CompileTimeOnlyError("rowNumber")

/**
 * Divides rows into a specified number of buckets. Maps to
 * `NTILE(n)`. Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => ntile(4).over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("NTILE")
@compileTimeOnly("Method `ntile` can only be used at compile time.")
def ntile[A: SqlNumber](x: A): Long =
    throw new CompileTimeOnlyError("ntile")

/**
 * Returns the first value in a window frame. Maps to
 * `FIRST_VALUE(expr)`. Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => firstValue(p.title).over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("FIRST_VALUE")
@compileTimeOnly("Method `firstValue` can only be used at compile time.")
def firstValue[A: AsSqlExpr](x: A)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("firstValue")

/**
 * Returns the first non-null value in a window frame. Maps to
 * `FIRST_VALUE(expr) IGNORE NULLS`. Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => firstValueIgnoreNulls(p.title).over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("FIRST_VALUE")
@compileTimeOnly("Method `firstValueIgnoreNulls` can only be used at compile time.")
def firstValueIgnoreNulls[A: AsSqlExpr](x: A)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("firstValueIgnoreNulls")

/**
 * Returns the last value in a window frame. Maps to
 * `LAST_VALUE(expr)`. Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => lastValue(p.title).over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("LAST_VALUE")
@compileTimeOnly("Method `lastValue` can only be used at compile time.")
def lastValue[A: AsSqlExpr](x: A)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("lastValue")

/**
 * Returns the last non-null value in a window frame. Maps to
 * `LAST_VALUE(expr) IGNORE NULLS`. Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => lastValueIgnoreNulls(p.title).over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("LAST_VALUE")
@compileTimeOnly("Method `lastValueIgnoreNulls` can only be used at compile time.")
def lastValueIgnoreNulls[A: AsSqlExpr](x: A)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("lastValueIgnoreNulls")

/**
 * Returns the N-th value in a window frame from the first row.
 * Maps to `NTH_VALUE(expr, n)`. Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => nthValue(p.title, 2).over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("NTH_VALUE")
@compileTimeOnly("Method `nthValue` can only be used at compile time.")
def nthValue[A: AsSqlExpr, N: SqlNumber](x: A, n: N)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("nthValue")

/**
 * Returns the N-th non-null value from the first row. Maps to
 * `NTH_VALUE(expr, n) IGNORE NULLS`. Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => nthValueIgnoreNulls(p.title, 2).over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("NTH_VALUE")
@compileTimeOnly("Method `nthValueIgnoreNulls` can only be used at compile time.")
def nthValueIgnoreNulls[A: AsSqlExpr, N: SqlNumber](x: A, n: N)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("nthValueIgnoreNulls")

/**
 * Returns the N-th value from the last row. Maps to
 * `NTH_VALUE(expr, n) FROM LAST`. Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => nthValueFromLast(p.title, 2).over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("NTH_VALUE")
@compileTimeOnly("Method `nthValueFromLast` can only be used at compile time.")
def nthValueFromLast[A: AsSqlExpr, N: SqlNumber](x: A, n: N)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("nthValueFromLast")

/**
 * Returns the N-th non-null value from the last row. Maps to
 * `NTH_VALUE(expr, n) FROM LAST IGNORE NULLS`. Must have an
 * `over` clause.
 *
 * {{{
 * from[Post].map(p => nthValueFromLastIgnoreNulls(p.title, 2).over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("NTH_VALUE")
@compileTimeOnly("Method `nthValueFromLastIgnoreNulls` can only be used at compile time.")
def nthValueFromLastIgnoreNulls[A: AsSqlExpr, N: SqlNumber](x: A, n: N)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("nthValueFromLastIgnoreNulls")

/**
 * Returns the value of a preceding row. Maps to `LAG(expr)`.
 * Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => lag(p.title).over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("LAG")
@compileTimeOnly("Method `lag` can only be used at compile time.")
def lag[A: AsSqlExpr](x: A)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("lag")

/**
 * Returns the non-null value of a preceding row. Maps to
 * `LAG(expr) IGNORE NULLS`. Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => lagIgnoreNulls(p.title).over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("LAG")
@compileTimeOnly("Method `lagIgnoreNulls` can only be used at compile time.")
def lagIgnoreNulls[A: AsSqlExpr](x: A)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("lagIgnoreNulls")

/**
 * Returns the value offset rows before. Maps to `LAG(expr, n)`.
 * Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => lag(p.title, 2).over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("LAG")
@compileTimeOnly("Method `lag` can only be used at compile time.")
def lag[A: AsSqlExpr, O: SqlNumber](x: A, offset: O)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("lag")

/**
 * Returns the non-null value offset rows before. Maps to
 * `LAG(expr, n) IGNORE NULLS`. Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => lagIgnoreNulls(p.title, 2).over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("LAG")
@compileTimeOnly("Method `lagIgnoreNulls` can only be used at compile time.")
def lagIgnoreNulls[A: AsSqlExpr, O: SqlNumber](x: A, offset: O)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("lagIgnoreNulls")

/**
 * Returns the value offset rows before, with a default for missing
 * rows. Maps to `LAG(expr, n, d)`. Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => lag(p.title, 2, "N/A").over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("LAG")
@compileTimeOnly("Method `lag` can only be used at compile time.")
def lag[A, O, D](x: A, offset: O, default: D)(using
    value: AsSqlExpr[A],
    offsetNumber: SqlNumber[O],
    defaultValue: AsSqlExpr[D],
    result: Return[A, D],
    toOption: ToOption[result.R]
): toOption.R =
    throw new CompileTimeOnlyError("lag")

/**
 * Returns the non-null value offset rows before, with a default
 * for missing rows. Maps to `LAG(expr, n, d) IGNORE NULLS`.
 * Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => lagIgnoreNulls(p.title, 2, "N/A").over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("LAG")
@compileTimeOnly("Method `lagIgnoreNulls` can only be used at compile time.")
def lagIgnoreNulls[A, O, D](x: A, offset: O, default: D)(using
    value: AsSqlExpr[A],
    offsetNumber: SqlNumber[O],
    defaultValue: AsSqlExpr[D],
    result: Return[A, D],
    toOption: ToOption[result.R]
): toOption.R =
    throw new CompileTimeOnlyError("lagIgnoreNulls")

/**
 * Returns the value of a following row. Maps to `LEAD(expr)`.
 * Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => lead(p.title).over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("LEAD")
@compileTimeOnly("Method `lead` can only be used at compile time.")
def lead[A: AsSqlExpr](x: A)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("lead")

/**
 * Returns the non-null value of a following row. Maps to
 * `LEAD(expr) IGNORE NULLS`. Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => leadIgnoreNulls(p.title).over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("LEAD")
@compileTimeOnly("Method `leadIgnoreNulls` can only be used at compile time.")
def leadIgnoreNulls[A: AsSqlExpr](x: A)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("leadIgnoreNulls")

/**
 * Returns the value offset rows after. Maps to `LEAD(expr, n)`.
 * Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => lead(p.title, 2).over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("LEAD")
@compileTimeOnly("Method `lead` can only be used at compile time.")
def lead[A: AsSqlExpr, O: SqlNumber](x: A, offset: O)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("lead")

/**
 * Returns the non-null value offset rows after. Maps to
 * `LEAD(expr, n) IGNORE NULLS`. Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => leadIgnoreNulls(p.title, 2).over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("LEAD")
@compileTimeOnly("Method `leadIgnoreNulls` can only be used at compile time.")
def leadIgnoreNulls[A: AsSqlExpr, O: SqlNumber](x: A, offset: O)(using toOption: ToOption[A]): toOption.R =
    throw new CompileTimeOnlyError("leadIgnoreNulls")

/**
 * Returns the value offset rows after, with a default for missing
 * rows. Maps to `LEAD(expr, n, d)`. Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => lead(p.title, 2, "N/A").over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("LEAD")
@compileTimeOnly("Method `lead` can only be used at compile time.")
def lead[A, O, D](x: A, offset: O, default: D)(using
    value: AsSqlExpr[A],
    offsetNumber: SqlNumber[O],
    defaultValue: AsSqlExpr[D],
    result: Return[A, D],
    toOption: ToOption[result.R]
): toOption.R =
    throw new CompileTimeOnlyError("lead")

/**
 * Returns the non-null value offset rows after, with a default
 * for missing rows. Maps to `LEAD(expr, n, d) IGNORE NULLS`.
 * Must have an `over` clause.
 *
 * {{{
 * from[Post].map(p => leadIgnoreNulls(p.title, 2, "N/A").over(partitionBy(p.channelId).sortBy(p.viewCount.desc)))
 * }}}
 */
@windowFunction("LEAD")
@compileTimeOnly("Method `leadIgnoreNulls` can only be used at compile time.")
def leadIgnoreNulls[A, O, D](x: A, offset: O, default: D)(using
    value: AsSqlExpr[A],
    offsetNumber: SqlNumber[O],
    defaultValue: AsSqlExpr[D],
    result: Return[A, D],
    toOption: ToOption[result.R]
): toOption.R =
    throw new CompileTimeOnlyError("leadIgnoreNulls")