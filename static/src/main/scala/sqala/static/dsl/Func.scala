package sqala.static.dsl

import sqala.metadata.{SqlNumber, SqlString}

import java.time.*
import scala.annotation.compileTimeOnly

/**
 * Extracts a substring starting from a position. Maps to
 * `SUBSTRING(expr FROM start)`. The first argument must be a string
 * expression, the second must be a numeric expression.
 *
 * {{{
 * from[Post].map(p => substring(p.title, 1))
 * }}}
 */
@scalarFunction("SUBSTRING", true)
@compileTimeOnly("Method `substring` can only be used at compile time.")
def substring[T: SqlString, S: SqlNumber](x: T, start: S): Option[String] =
    throw new CompileTimeOnlyError("substring")

/**
 * Extracts a substring of a given length. Maps to
 * `SUBSTRING(expr FROM start FOR end)`. The first argument must be
 * a string expression, the second and third must be numeric
 * expressions.
 *
 * {{{
 * from[Post].map(p => substring(p.title, 1, 5))
 * }}}
 */
@scalarFunction("SUBSTRING", true)
@compileTimeOnly("Method `substring` can only be used at compile time.")
def substring[T: SqlString, S: SqlNumber, E: SqlNumber](x: T, start: S, end: E): Option[String] =
    throw new CompileTimeOnlyError("substring")

/**
 * Converts a string to uppercase. Maps to `UPPER(expr)`.
 *
 * {{{
 * from[Post].map(p => upper(p.title))
 * }}}
 */
@scalarFunction("UPPER", true)
@compileTimeOnly("Method `upper` can only be used at compile time.")
def upper[T: SqlString](x: T): T =
    throw new CompileTimeOnlyError("upper")

/**
 * Converts a string to lowercase. Maps to `LOWER(expr)`.
 *
 * {{{
 * from[Post].map(p => lower(p.title))
 * }}}
 */
@scalarFunction("LOWER", true)
@compileTimeOnly("Method `lower` can only be used at compile time.")
def lower[T: SqlString](x: T): T =
    throw new CompileTimeOnlyError("lower")

/**
 * Left-pads a string to a given length. Maps to `LPAD(expr, n)`.
 * The first argument must be a string expression, the second must
 * be a numeric expression.
 *
 * {{{
 * from[Post].map(p => lpad(p.title, 10))
 * }}}
 */
@scalarFunction("LPAD", true)
@compileTimeOnly("Method `lpad` can only be used at compile time.")
def lpad[T: SqlString, N: SqlNumber](x: T, n: N): Option[String] =
    throw new CompileTimeOnlyError("lpad")

/**
 * Left-pads a string with a custom pad character. Maps to
 * `LPAD(expr, n, pad)`. The first and third arguments must be
 * string expressions, the second must be a numeric expression.
 *
 * {{{
 * from[Post].map(p => lpad(p.title, 10, " "))
 * }}}
 */
@scalarFunction("LPAD", true)
@compileTimeOnly("Method `lpad` can only be used at compile time.")
def lpad[T: SqlString, N: SqlNumber, P: SqlString](x: T, n: N, pad: P): Option[String] =
    throw new CompileTimeOnlyError("lpad")

/**
 * Right-pads a string to a given length. Maps to `RPAD(expr, n)`.
 * The first argument must be a string expression, the second must
 * be a numeric expression.
 *
 * {{{
 * from[Post].map(p => rpad(p.title, 10))
 * }}}
 */
@scalarFunction("RPAD", true)
@compileTimeOnly("Method `rpad` can only be used at compile time.")
def rpad[T: SqlString, N: SqlNumber](x: T, n: N): Option[String] =
    throw new CompileTimeOnlyError("rpad")

/**
 * Right-pads a string with a custom pad character. Maps to
 * `RPAD(expr, n, pad)`. The first and third arguments must be
 * string expressions, the second must be a numeric expression.
 *
 * {{{
 * from[Post].map(p => rpad(p.title, 10, " "))
 * }}}
 */
@scalarFunction("RPAD", true)
@compileTimeOnly("Method `rpad` can only be used at compile time.")
def rpad[T: SqlString, N: SqlNumber, P: SqlString](x: T, n: N, pad: P): Option[String] =
    throw new CompileTimeOnlyError("rpad")

/**
 * Trims whitespace from both sides of a string. Maps to
 * `BTRIM(expr)`.
 *
 * {{{
 * from[Post].map(p => btrim(p.title))
 * }}}
 */
@scalarFunction("BTRIM", true)
@compileTimeOnly("Method `btrim` can only be used at compile time.")
def btrim[A: SqlString](x: A): Option[String] =
    throw new CompileTimeOnlyError("btrim")

/**
 * Trims specified characters from both sides of a string. Maps to
 * `BTRIM(expr, chars)`.
 *
 * {{{
 * from[Post].map(p => btrim(p.title, " "))
 * }}}
 */
@scalarFunction("BTRIM", true)
@compileTimeOnly("Method `btrim` can only be used at compile time.")
def btrim[A: SqlString, B: SqlString](x: A, y: B): Option[String] =
    throw new CompileTimeOnlyError("btrim")

/**
 * Trims whitespace from the left side of a string. Maps to
 * `LTRIM(expr)`.
 *
 * {{{
 * from[Post].map(p => ltrim(p.title))
 * }}}
 */
@scalarFunction("LTRIM", true)
@compileTimeOnly("Method `ltrim` can only be used at compile time.")
def ltrim[A: SqlString](x: A): Option[String] =
    throw new CompileTimeOnlyError("ltrim")

/**
 * Trims specified characters from the left side of a string.
 * Maps to `LTRIM(expr, chars)`.
 *
 * {{{
 * from[Post].map(p => ltrim(p.title, " "))
 * }}}
 */
@scalarFunction("LTRIM", true)
@compileTimeOnly("Method `ltrim` can only be used at compile time.")
def ltrim[A: SqlString, B: SqlString](x: A, y: B): Option[String] =
    throw new CompileTimeOnlyError("ltrim")

/**
 * Trims whitespace from the right side of a string. Maps to
 * `RTRIM(expr)`.
 *
 * {{{
 * from[Post].map(p => rtrim(p.title))
 * }}}
 */
@scalarFunction("RTRIM", true)
@compileTimeOnly("Method `rtrim` can only be used at compile time.")
def rtrim[A: SqlString](x: A): Option[String] =
    throw new CompileTimeOnlyError("rtrim")

/**
 * Trims specified characters from the right side of a string.
 * Maps to `RTRIM(expr, chars)`.
 *
 * {{{
 * from[Post].map(p => rtrim(p.title, " "))
 * }}}
 */
@scalarFunction("RTRIM", true)
@compileTimeOnly("Method `rtrim` can only be used at compile time.")
def rtrim[A: SqlString, B: SqlString](x: A, y: B): Option[String] =
    throw new CompileTimeOnlyError("rtrim")

/**
 * Replaces a substring starting from a position. Maps to
 * `OVERLAY(expr PLACING placing FROM start)`. The first two
 * arguments must be string expressions, the third must be a numeric
 * expression.
 *
 * {{{
 * from[Post].map(p => overlay(p.title, "abc", 1))
 * }}}
 */
@scalarFunction("OVERLAY", true)
@compileTimeOnly("Method `overlay` can only be used at compile time.")
def overlay[A: SqlString, B: SqlString, S: SqlNumber](x: A, y: B, start: S): Option[String] =
    throw new CompileTimeOnlyError("overlay")

/**
 * Replaces a substring of a given length. Maps to
 * `OVERLAY(expr PLACING placing FROM start FOR end)`. The first
 * two arguments must be string expressions, the third and fourth
 * must be numeric expressions.
 *
 * {{{
 * from[Post].map(p => overlay(p.title, "abc", 1, 3))
 * }}}
 */
@scalarFunction("OVERLAY", true)
@compileTimeOnly("Method `overlay` can only be used at compile time.")
def overlay[A: SqlString, B: SqlString, S: SqlNumber, E: SqlNumber](x: A, y: B, start: S, end: E): Option[String] =
    throw new CompileTimeOnlyError("overlay")

/**
 * Tests whether a string matches a regular expression. Maps to
 * `REGEXP_LIKE(expr, pattern)`. Typically used in `filter` clause.
 * Both arguments must be string expressions.
 *
 * {{{
 * from[Post].filter(p => regexpLike(p.title, "^[A-Z]"))
 * }}}
 */
@scalarFunction("REGEXP_LIKE", true)
@compileTimeOnly("Method `regexpLike` can only be used at compile time.")
def regexpLike[A: SqlString, B: SqlString](x: A, y: B): Option[Boolean] =
    throw new CompileTimeOnlyError("regexpLike")

/**
 * Finds the position of a substring. Maps to `POSITION(x IN y)`.
 * Both arguments must be string expressions.
 *
 * {{{
 * from[Post].map(p => position("abc", p.title))
 * }}}
 */
@scalarFunction("POSITION", true)
@compileTimeOnly("Method `position` can only be used at compile time.")
def position[A: SqlString, B: SqlString](x: A, y: B): Int =
    throw new CompileTimeOnlyError("position")

/**
 * Returns the character length of a string. Maps to
 * `CHAR_LENGTH(expr)`.
 *
 * {{{
 * from[Post].map(p => charLength(p.title))
 * }}}
 */
@scalarFunction("CHAR_LENGTH", true)
@compileTimeOnly("Method `charLength` can only be used at compile time.")
def charLength[A: SqlString](x: A): Option[Int] =
    throw new CompileTimeOnlyError("charLength")

/**
 * Returns the byte length of a string. Maps to `OCTET_LENGTH(expr)`.
 *
 * {{{
 * from[Post].map(p => octetLength(p.title))
 * }}}
 */
@scalarFunction("OCTET_LENGTH", true)
@compileTimeOnly("Method `octetLength` can only be used at compile time.")
def octetLength[A: SqlString](x: A): Option[Int] =
    throw new CompileTimeOnlyError("octetLength")

/**
 * Computes the absolute value. Maps to `ABS(expr)`.
 *
 * {{{
 * from[Post].map(p => abs(p.likeCount))
 * }}}
 */
@scalarFunction("ABS", true)
@compileTimeOnly("Method `abs` can only be used at compile time.")
def abs[A: SqlNumber](x: A): A =
    throw new CompileTimeOnlyError("abs")

/**
 * Computes the remainder of division. Maps to `MOD(x, y)`.
 *
 * {{{
 * from[Post].map(p => mod(p.likeCount, 10))
 * }}}
 */
@scalarFunction("MOD", true)
@compileTimeOnly("Method `mod` can only be used at compile time.")
def mod[A: SqlNumber, B: SqlNumber](x: A, y: B): Option[BigDecimal] =
    throw new CompileTimeOnlyError("mod")

/**
 * Computes the sine. Maps to `SIN(expr)`.
 *
 * {{{
 * from[Post].map(p => sin(p.likeCount))
 * }}}
 */
@scalarFunction("SIN", true)
@compileTimeOnly("Method `sin` can only be used at compile time.")
def sin[A: SqlNumber](x: A): Option[BigDecimal] =
    throw new CompileTimeOnlyError("sin")

/**
 * Computes the cosine. Maps to `COS(expr)`.
 *
 * {{{
 * from[Post].map(p => cos(p.likeCount))
 * }}}
 */
@scalarFunction("COS", true)
@compileTimeOnly("Method `cos` can only be used at compile time.")
def cos[A: SqlNumber](x: A): Option[BigDecimal] =
    throw new CompileTimeOnlyError("cos")

/**
 * Computes the tangent. Maps to `TAN(expr)`.
 *
 * {{{
 * from[Post].map(p => tan(p.likeCount))
 * }}}
 */
@scalarFunction("TAN", true)
@compileTimeOnly("Method `tan` can only be used at compile time.")
def tan[A: SqlNumber](x: A): Option[BigDecimal] =
    throw new CompileTimeOnlyError("tan")

/**
 * Computes the hyperbolic sine. Maps to `SINH(expr)`.
 *
 * {{{
 * from[Post].map(p => sinh(p.likeCount))
 * }}}
 */
@scalarFunction("SINH", true)
@compileTimeOnly("Method `sinh` can only be used at compile time.")
def sinh[A: SqlNumber](x: A): Option[BigDecimal] =
    throw new CompileTimeOnlyError("sinh")

/**
 * Computes the hyperbolic cosine. Maps to `COSH(expr)`.
 *
 * {{{
 * from[Post].map(p => cosh(p.likeCount))
 * }}}
 */
@scalarFunction("COSH", true)
@compileTimeOnly("Method `cosh` can only be used at compile time.")
def cosh[A: SqlNumber](x: A): Option[BigDecimal] =
    throw new CompileTimeOnlyError("cosh")

/**
 * Computes the hyperbolic tangent. Maps to `TANH(expr)`.
 *
 * {{{
 * from[Post].map(p => tanh(p.likeCount))
 * }}}
 */
@scalarFunction("TANH", true)
@compileTimeOnly("Method `tanh` can only be used at compile time.")
def tanh[A: SqlNumber](x: A): Option[BigDecimal] =
    throw new CompileTimeOnlyError("tanh")

/**
 * Computes the arc sine. Maps to `ASIN(expr)`.
 *
 * {{{
 * from[Post].map(p => asin(p.likeCount))
 * }}}
 */
@scalarFunction("ASIN", true)
@compileTimeOnly("Method `asin` can only be used at compile time.")
def asin[A: SqlNumber](x: A): Option[BigDecimal] =
    throw new CompileTimeOnlyError("asin")

/**
 * Computes the arc cosine. Maps to `ACOS(expr)`.
 *
 * {{{
 * from[Post].map(p => acos(p.likeCount))
 * }}}
 */
@scalarFunction("ACOS", true)
@compileTimeOnly("Method `acos` can only be used at compile time.")
def acos[A: SqlNumber](x: A): Option[BigDecimal] =
    throw new CompileTimeOnlyError("acos")

/**
 * Computes the arc tangent. Maps to `ATAN(expr)`.
 *
 * {{{
 * from[Post].map(p => atan(p.likeCount))
 * }}}
 */
@scalarFunction("ATAN", true)
@compileTimeOnly("Method `atan` can only be used at compile time.")
def atan[A: SqlNumber](x: A): Option[BigDecimal] =
    throw new CompileTimeOnlyError("atan")

/**
 * Computes the logarithm to a given base. Maps to `LOG(base, expr)`.
 *
 * {{{
 * from[Post].map(p => log(10, p.likeCount))
 * }}}
 */
@scalarFunction("LOG", true)
@compileTimeOnly("Method `log` can only be used at compile time.")
def log[A: SqlNumber, B: SqlNumber](x: A, y: B): Option[BigDecimal] =
    throw new CompileTimeOnlyError("log")

/**
 * Computes the base-10 logarithm. Maps to `LOG10(expr)`.
 *
 * {{{
 * from[Post].map(p => log10(p.likeCount))
 * }}}
 */
@scalarFunction("LOG10", true)
@compileTimeOnly("Method `log10` can only be used at compile time.")
def log10[A: SqlNumber](x: A): Option[BigDecimal] =
    throw new CompileTimeOnlyError("log10")

/**
 * Computes the natural logarithm. Maps to `LN(expr)`.
 *
 * {{{
 * from[Post].map(p => ln(p.likeCount))
 * }}}
 */
@scalarFunction("LN", true)
@compileTimeOnly("Method `ln` can only be used at compile time.")
def ln[A: SqlNumber](x: A): Option[BigDecimal] =
    throw new CompileTimeOnlyError("ln")

/**
 * Computes e raised to a power. Maps to `EXP(expr)`.
 *
 * {{{
 * from[Post].map(p => exp(p.likeCount))
 * }}}
 */
@scalarFunction("EXP", true)
@compileTimeOnly("Method `exp` can only be used at compile time.")
def exp[A: SqlNumber](x: A): Option[BigDecimal] =
    throw new CompileTimeOnlyError("exp")

/**
 * Computes a value raised to a power. Maps to `POWER(x, y)`.
 *
 * {{{
 * from[Post].map(p => power(p.likeCount, 2))
 * }}}
 */
@scalarFunction("POWER", true)
@compileTimeOnly("Method `power` can only be used at compile time.")
def power[A: SqlNumber, B: SqlNumber](x: A, y: B): Option[BigDecimal] =
    throw new CompileTimeOnlyError("power")

/**
 * Computes the square root. Maps to `SQRT(expr)`.
 *
 * {{{
 * from[Post].map(p => sqrt(p.likeCount))
 * }}}
 */
@scalarFunction("SQRT", true)
@compileTimeOnly("Method `sqrt` can only be used at compile time.")
def sqrt[A: SqlNumber](x: A): Option[BigDecimal] =
    throw new CompileTimeOnlyError("sqrt")

/**
 * Rounds down to the nearest integer. Maps to `FLOOR(expr)`.
 *
 * {{{
 * from[Post].map(p => floor(p.likeCount))
 * }}}
 */
@scalarFunction("FLOOR", true)
@compileTimeOnly("Method `floor` can only be used at compile time.")
def floor[A: SqlNumber](x: A): Option[BigDecimal] =
    throw new CompileTimeOnlyError("floor")

/**
 * Rounds up to the nearest integer. Maps to `CEIL(expr)`.
 *
 * {{{
 * from[Post].map(p => ceil(p.likeCount))
 * }}}
 */
@scalarFunction("CEIL", true)
@compileTimeOnly("Method `ceil` can only be used at compile time.")
def ceil[A: SqlNumber](x: A): Option[BigDecimal] =
    throw new CompileTimeOnlyError("ceil")

/**
 * Rounds to a given number of decimal places. Maps to
 * `ROUND(expr, n)`.
 *
 * {{{
 * from[Post].map(p => round(p.likeCount, 2))
 * }}}
 */
@scalarFunction("ROUND", true)
@compileTimeOnly("Method `round` can only be used at compile time.")
def round[A: SqlNumber, B: SqlNumber](x: A, y: B): Option[BigDecimal] =
    throw new CompileTimeOnlyError("round")

/**
 * Computes the bucket number for a value in a histogram. Maps to
 * `WIDTH_BUCKET(x, min, max, num)`.
 *
 * {{{
 * from[Post].map(p => widthBucket(p.likeCount, 0, 100, 10))
 * }}}
 */
@scalarFunction("WIDTH_BUCKET", true)
@compileTimeOnly("Method `widthBucket` can only be used at compile time.")
def widthBucket[A: SqlNumber, B: SqlNumber, C: SqlNumber, D: SqlNumber](
    x: A,
    min: B,
    max: C,
    num: D
): Option[Int] =
    throw new CompileTimeOnlyError("widthBucket")

/**
 * Returns the current date. Maps to `CURRENT_DATE`.
 *
 * {{{
 * from[Post].map(p => currentDate())
 * }}}
 */
@scalarFunction("CURRENT_DATE", false)
@compileTimeOnly("Method `currentDate` can only be used at compile time.")
def currentDate(): LocalDate =
    throw new CompileTimeOnlyError("currentDate")

/**
 * Returns the current time with timezone. Maps to `CURRENT_TIME`.
 *
 * {{{
 * from[Post].map(p => currentTime())
 * }}}
 */
@scalarFunction("CURRENT_TIME", false)
@compileTimeOnly("Method `currentTime` can only be used at compile time.")
def currentTime(): OffsetTime =
    throw new CompileTimeOnlyError("currentTime")

/**
 * Returns the current timestamp with timezone. Maps to
 * `CURRENT_TIMESTAMP`.
 *
 * {{{
 * from[Post].map(p => currentTimestamp())
 * }}}
 */
@scalarFunction("CURRENT_TIMESTAMP", false)
@compileTimeOnly("Method `currentTimestamp` can only be used at compile time.")
def currentTimestamp(): OffsetDateTime =
    throw new CompileTimeOnlyError("currentTimestamp")

/**
 * Returns the current local time without timezone. Maps to
 * `LOCALTIME`.
 *
 * {{{
 * from[Post].map(p => localTime())
 * }}}
 */
@scalarFunction("LOCALTIME", false)
@compileTimeOnly("Method `localTime` can only be used at compile time.")
def localTime(): LocalTime =
    throw new CompileTimeOnlyError("localTime")

/**
 * Returns the current local timestamp without timezone. Maps to
 * `LOCALTIMESTAMP`.
 *
 * {{{
 * from[Post].map(p => localTimestamp())
 * }}}
 */
@scalarFunction("LOCALTIMESTAMP", false)
@compileTimeOnly("Method `localTimestamp` can only be used at compile time.")
def localTimestamp(): LocalDateTime =
    throw new CompileTimeOnlyError("localTimestamp")