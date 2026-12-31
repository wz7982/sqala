package sqala.static.dsl

import sqala.metadata.{AsSqlExpr, SqlNumber, SqlString}

import scala.annotation.compileTimeOnly

/**
 * Counts all rows. Maps to `COUNT(*)`.
 *
 * {{{
 * from[Post].map(p => count())
 * }}}
 */
@aggFunction("COUNT")
@compileTimeOnly("Method `count` can only be used at compile time.")
def count(): Long =
    throw new CompileTimeOnlyError("count")

/**
 * Counts non-null values of an expression. Maps to `COUNT(expr)`.
 * Aggregate functions, window functions, and other expressions
 * not allowed in aggregate calls are rejected at compile time.
 *
 * {{{
 * from[Post].map(p => count(p.likeCount))
 * }}}
 */
@aggFunction("COUNT")
@compileTimeOnly("Method `count` can only be used at compile time.")
def count[T: AsSqlExpr](x: T): Long =
    throw new CompileTimeOnlyError("count")

/**
 * Counts distinct non-null values of an expression. Maps to
 * `COUNT(DISTINCT expr)`. Aggregate functions, window functions,
 * and other expressions not allowed in aggregate calls are rejected
 * at compile time.
 *
 * {{{
 * from[Post].map(p => countDistinct(p.likeCount))
 * }}}
 */
@aggFunction("COUNT")
@compileTimeOnly("Method `countDistinct` can only be used at compile time.")
def countDistinct[T](x: T): Long =
    throw new CompileTimeOnlyError("countDistinct")

/**
 * Computes the sum of a numeric expression. Maps to `SUM(expr)`.
 * Returns an optional result, since `SUM` is `NULL` when all values
 * are null. Aggregate functions, window functions, and other
 * expressions not allowed in aggregate calls are rejected at
 * compile time.
 *
 * {{{
 * from[Post].map(p => sum(p.likeCount))
 * }}}
 */
@aggFunction("SUM")
@compileTimeOnly("Method `sum` can only be used at compile time.")
def sum[T: SqlNumber](x: T): Option[BigDecimal] =
    throw new CompileTimeOnlyError("sum")

/**
 * Computes the average of a numeric expression. Maps to
 * `AVG(expr)`. Aggregate functions, window functions, and other
 * expressions not allowed in aggregate calls are rejected at
 * compile time.
 *
 * {{{
 * from[Post].map(p => avg(p.likeCount))
 * }}}
 */
@aggFunction("AVG")
@compileTimeOnly("Method `avg` can only be used at compile time.")
def avg[T: SqlNumber](x: T): Option[BigDecimal] =
    throw new CompileTimeOnlyError("avg")

/**
 * Computes the maximum value of an expression. Maps to `MAX(expr)`.
 * Returns an optional result. Aggregate functions, window functions,
 * and other expressions not allowed in aggregate calls are rejected
 * at compile time.
 *
 * {{{
 * from[Post].map(p => max(p.likeCount))
 * }}}
 */
@aggFunction("MAX")
@compileTimeOnly("Method `max` can only be used at compile time.")
def max[T: AsSqlExpr](x: T)(using toOption: ToOption[T]): toOption.R =
    throw new CompileTimeOnlyError("max")

/**
 * Computes the minimum value of an expression. Maps to `MIN(expr)`.
 * Returns an optional result. Aggregate functions, window functions,
 * and other expressions not allowed in aggregate calls are rejected
 * at compile time.
 *
 * {{{
 * from[Post].map(p => min(p.likeCount))
 * }}}
 */
@aggFunction("MIN")
@compileTimeOnly("Method `min` can only be used at compile time.")
def min[T: AsSqlExpr](x: T)(using toOption: ToOption[T]): toOption.R =
    throw new CompileTimeOnlyError("min")

/**
 * Returns an arbitrary non-null value from a group. Maps to
 * `ANY_VALUE(expr)`. Typically used in `map` clause with
 * `groupBy` to pick a representative value. Aggregate functions,
 * window functions, and other expressions not allowed in aggregate
 * calls are rejected at compile time.
 *
 * {{{
 * from[Post].map(p => anyValue(p.title))
 * }}}
 */
@aggFunction("ANY_VALUE")
@compileTimeOnly("Method `anyValue` can only be used at compile time.")
def anyValue[T: AsSqlExpr](x: T)(using toOption: ToOption[T]): toOption.R =
    throw new CompileTimeOnlyError("anyValue")

/**
 * Computes the population standard deviation of a numeric expression.
 * Maps to `STDDEV_POP(expr)`. Aggregate functions, window functions,
 * and other expressions not allowed in aggregate calls are rejected
 * at compile time.
 *
 * {{{
 * from[Post].map(p => stddevPop(p.likeCount))
 * }}}
 */
@aggFunction("STDDEV_POP")
@compileTimeOnly("Method `stddevPop` can only be used at compile time.")
def stddevPop[T: SqlNumber](x: T): Option[BigDecimal] =
    throw new CompileTimeOnlyError("stddevPop")

/**
 * Computes the sample standard deviation of a numeric expression.
 * Maps to `STDDEV_SAMP(expr)`. Aggregate functions, window functions,
 * and other expressions not allowed in aggregate calls are rejected
 * at compile time.
 *
 * {{{
 * from[Post].map(p => stddevSamp(p.likeCount))
 * }}}
 */
@aggFunction("STDDEV_SAMP")
@compileTimeOnly("Method `stddevSamp` can only be used at compile time.")
def stddevSamp[T: SqlNumber](x: T): Option[BigDecimal] =
    throw new CompileTimeOnlyError("stddevSamp")

/**
 * Computes the population variance of a numeric expression.
 * Maps to `VAR_POP(expr)`. Aggregate functions, window functions,
 * and other expressions not allowed in aggregate calls are rejected
 * at compile time.
 *
 * {{{
 * from[Post].map(p => varPop(p.likeCount))
 * }}}
 */
@aggFunction("VAR_POP")
@compileTimeOnly("Method `varPop` can only be used at compile time.")
def varPop[T: SqlNumber](x: T): Option[BigDecimal] =
    throw new CompileTimeOnlyError("varPop")

/**
 * Computes the sample variance of a numeric expression.
 * Maps to `VAR_SAMP(expr)`. Aggregate functions, window functions,
 * and other expressions not allowed in aggregate calls are rejected
 * at compile time.
 *
 * {{{
 * from[Post].map(p => varSamp(p.likeCount))
 * }}}
 */
@aggFunction("VAR_SAMP")
@compileTimeOnly("Method `varSamp` can only be used at compile time.")
def varSamp[T: SqlNumber](x: T): Option[BigDecimal] =
    throw new CompileTimeOnlyError("varSamp")

/**
 * Computes the population covariance of two numeric expressions.
 * Maps to `COVAR_POP(x, y)`. Both arguments must be numeric
 * expressions. Aggregate functions, window functions, and other
 * expressions not allowed in aggregate calls are rejected at
 * compile time.
 *
 * {{{
 * from[Post].map(p => covarPop(p.likeCount, p.viewCount))
 * }}}
 */
@aggFunction("COVAR_POP")
@compileTimeOnly("Method `covarPop` can only be used at compile time.")
def covarPop[A: SqlNumber, B: SqlNumber](x: A, y: B): Option[BigDecimal] =
    throw new CompileTimeOnlyError("covarPop")

/**
 * Computes the sample covariance of two numeric expressions.
 * Maps to `COVAR_SAMP(x, y)`. Both arguments must be numeric
 * expressions. Aggregate functions, window functions, and other
 * expressions not allowed in aggregate calls are rejected at
 * compile time.
 *
 * {{{
 * from[Post].map(p => covarSamp(p.likeCount, p.viewCount))
 * }}}
 */
@aggFunction("COVAR_SAMP")
@compileTimeOnly("Method `covarSamp` can only be used at compile time.")
def covarSamp[A: SqlNumber, B: SqlNumber](x: A, y: B): Option[BigDecimal] =
    throw new CompileTimeOnlyError("covarSamp")

/**
 * Computes the correlation coefficient of two numeric expressions.
 * Maps to `CORR(x, y)`. Both arguments must be numeric expressions.
 * Aggregate functions, window functions, and other expressions not
 * allowed in aggregate calls are rejected at compile time.
 *
 * {{{
 * from[Post].map(p => corr(p.likeCount, p.viewCount))
 * }}}
 */
@aggFunction("CORR")
@compileTimeOnly("Method `corr` can only be used at compile time.")
def corr[A: SqlNumber, B: SqlNumber](x: A, y: B): Option[BigDecimal] =
    throw new CompileTimeOnlyError("corr")

/**
 * Computes the slope of the linear regression line for two numeric
 * expressions. Maps to `REGR_SLOPE(x, y)`. Both arguments must be
 * numeric expressions. Aggregate functions, window functions, and
 * other expressions not allowed in aggregate calls are rejected at
 * compile time.
 *
 * {{{
 * from[Post].map(p => regrSlope(p.likeCount, p.viewCount))
 * }}}
 */
@aggFunction("REGR_SLOPE")
@compileTimeOnly("Method `regrSlope` can only be used at compile time.")
def regrSlope[A: SqlNumber, B: SqlNumber](x: A, y: B): Option[BigDecimal] =
    throw new CompileTimeOnlyError("regrSlope")

/**
 * Computes the intercept of the linear regression line for two
 * numeric expressions. Maps to `REGR_INTERCEPT(x, y)`. Both arguments
 * must be numeric expressions. Aggregate functions, window functions,
 * and other expressions not allowed in aggregate calls are rejected at
 * compile time.
 *
 * {{{
 * from[Post].map(p => regrIntercept(p.likeCount, p.viewCount))
 * }}}
 */
@aggFunction("REGR_INTERCEPT")
@compileTimeOnly("Method `regrIntercept` can only be used at compile time.")
def regrIntercept[A: SqlNumber, B: SqlNumber](x: A, y: B): Option[BigDecimal] =
    throw new CompileTimeOnlyError("regrIntercept")

/**
 * Computes the number of non-null pairs for linear regression.
 * Maps to `REGR_COUNT(x, y)`. Both arguments must be numeric
 * expressions. Aggregate functions, window functions, and other
 * expressions not allowed in aggregate calls are rejected at
 * compile time.
 *
 * {{{
 * from[Post].map(p => regrCount(p.likeCount, p.viewCount))
 * }}}
 */
@aggFunction("REGR_COUNT")
@compileTimeOnly("Method `regrCount` can only be used at compile time.")
def regrCount[A: SqlNumber, B: SqlNumber](x: A, y: B): Long =
    throw new CompileTimeOnlyError("regrCount")

/**
 * Computes the R-squared of the linear regression for two numeric
 * expressions. Maps to `REGR_R2(x, y)`. Both arguments must be
 * numeric expressions. Aggregate functions, window functions, and
 * other expressions not allowed in aggregate calls are rejected at
 * compile time.
 *
 * {{{
 * from[Post].map(p => regrR2(p.likeCount, p.viewCount))
 * }}}
 */
@aggFunction("REGR_R2")
@compileTimeOnly("Method `regrR2` can only be used at compile time.")
def regrR2[A: SqlNumber, B: SqlNumber](x: A, y: B): Option[BigDecimal] =
    throw new CompileTimeOnlyError("regrR2")

/**
 * Computes the average of the independent variable for linear
 * regression. Maps to `REGR_AVGX(x, y)`. Both arguments must be
 * numeric expressions. Aggregate functions, window functions, and
 * other expressions not allowed in aggregate calls are rejected at
 * compile time.
 *
 * {{{
 * from[Post].map(p => regrAvgx(p.likeCount, p.viewCount))
 * }}}
 */
@aggFunction("REGR_AVGX")
@compileTimeOnly("Method `regrAvgx` can only be used at compile time.")
def regrAvgx[A: SqlNumber, B: SqlNumber](x: A, y: B): Option[BigDecimal] =
    throw new CompileTimeOnlyError("regrAvgx")

/**
 * Computes the average of the dependent variable for linear
 * regression. Maps to `REGR_AVGY(x, y)`. Both arguments must be
 * numeric expressions. Aggregate functions, window functions, and
 * other expressions not allowed in aggregate calls are rejected at
 * compile time.
 *
 * {{{
 * from[Post].map(p => regrAvgy(p.likeCount, p.viewCount))
 * }}}
 */
@aggFunction("REGR_AVGY")
@compileTimeOnly("Method `regrAvgy` can only be used at compile time.")
def regrAvgy[A: SqlNumber, B: SqlNumber](x: A, y: B): Option[BigDecimal] =
    throw new CompileTimeOnlyError("regrAvgy")

/**
 * Computes the sum of squares of the independent variable for linear
 * regression. Maps to `REGR_SXX(x, y)`. Both arguments must be
 * numeric expressions. Aggregate functions, window functions, and
 * other expressions not allowed in aggregate calls are rejected at
 * compile time.
 *
 * {{{
 * from[Post].map(p => regrSxx(p.likeCount, p.viewCount))
 * }}}
 */
@aggFunction("REGR_SXX")
@compileTimeOnly("Method `regrSxx` can only be used at compile time.")
def regrSxx[A: SqlNumber, B: SqlNumber](x: A, y: B): Option[BigDecimal] =
    throw new CompileTimeOnlyError("regrSxx")

/**
 * Computes the sum of squares of the dependent variable for linear
 * regression. Maps to `REGR_SYY(x, y)`. Both arguments must be
 * numeric expressions. Aggregate functions, window functions, and
 * other expressions not allowed in aggregate calls are rejected at
 * compile time.
 *
 * {{{
 * from[Post].map(p => regrSyy(p.likeCount, p.viewCount))
 * }}}
 */
@aggFunction("REGR_SYY")
@compileTimeOnly("Method `regrSyy` can only be used at compile time.")
def regrSyy[A: SqlNumber, B: SqlNumber](x: A, y: B): Option[BigDecimal] =
    throw new CompileTimeOnlyError("regrSyy")

/**
 * Computes the sum of cross products for linear regression.
 * Maps to `REGR_SXY(x, y)`. Both arguments must be numeric
 * expressions. Aggregate functions, window functions, and other
 * expressions not allowed in aggregate calls are rejected at
 * compile time.
 *
 * {{{
 * from[Post].map(p => regrSxy(p.likeCount, p.viewCount))
 * }}}
 */
@aggFunction("REGR_SXY")
@compileTimeOnly("Method `regrSxy` can only be used at compile time.")
def regrSxy[A: SqlNumber, B: SqlNumber](x: A, y: B): Option[BigDecimal] =
    throw new CompileTimeOnlyError("regrSxy")

/**
 * Computes a continuous percentile over a group. Maps to
 * `PERCENTILE_CONT(expr)`. The first argument is a numeric
 * expression, the second is a sort specification on a numeric
 * expression.
 * Aggregate functions, window functions, and other expressions not
 * allowed in aggregate calls are rejected at compile time.
 *
 * {{{
 * from[Post].map(p => percentileCont(0.5, p.likeCount.desc))
 * }}}
 */
@aggFunction("PERCENTILE_CONT")
@compileTimeOnly("Method `percentileCont` can only be used at compile time.")
def percentileCont[T: SqlNumber, ST: SqlNumber](x: T, withinGroup: ST)(using toOption: ToOption[ST]): toOption.R =
    throw new CompileTimeOnlyError("percentileCont")

/**
 * Computes a discrete percentile over a group. Maps to
 * `PERCENTILE_DISC(expr)`. The first argument is a numeric
 * expression, the second is a sort specification on a numeric
 * expression.
 * Aggregate functions, window functions, and other expressions not
 * allowed in aggregate calls are rejected at compile time.
 *
 * {{{
 * from[Post].map(p => percentileDisc(0.5, p.likeCount.desc))
 * }}}
 */
@aggFunction("PERCENTILE_DISC")
@compileTimeOnly("Method `percentileDisc` can only be used at compile time.")
def percentileDisc[T: SqlNumber, ST: SqlNumber](x: T, withinGroup: ST)(using toOption: ToOption[ST]): toOption.R =
    throw new CompileTimeOnlyError("percentileDisc")

/**
 * Concatenates string values with a separator, ordered by a sort
 * specification. Maps to `LISTAGG(expr, separator)`. Both arguments
 * must be string expressions, the third is a sort specification.
 * Aggregate functions, window functions, and other expressions not
 * allowed in aggregate calls are rejected at compile time.
 *
 * {{{
 * from[Post].map(p => listAgg(p.title, ", ", p.id.desc))
 * }}}
 */
@aggFunction("LISTAGG")
@compileTimeOnly("Method `listAgg` can only be used at compile time.")
def listAgg[T: SqlString, S: SqlString, ST](x: T, separator: S, withinGroup: ST): Option[String] =
    throw new CompileTimeOnlyError("listAgg")

/**
 * Alias of `listAgg`, provided for users familiar with `STRING_AGG`.
 * {{{
 * from[Post].map(p => stringAgg(p.title, ", ", p.id.desc))
 * }}}
 */
@aggFunction("LISTAGG")
@compileTimeOnly("Method `stringAgg` can only be used at compile time.")
def stringAgg[T: SqlString, S: SqlString, ST](x: T, separator: S, withinGroup: ST): Option[String] =
    throw new CompileTimeOnlyError("stringAgg")

/**
 * Alias of `listAgg`, provided for users familiar with `GROUP_CONCAT`.
 * {{{
 * from[Post].map(p => groupConcat(p.title, ", ", p.id.desc))
 * }}}
 */
@aggFunction("LISTAGG")
@compileTimeOnly("Method `groupConcat` can only be used at compile time.")
def groupConcat[T: SqlString, S: SqlString, ST](x: T, separator: S, withinGroup: ST): Option[String] =
    throw new CompileTimeOnlyError("groupConcat")