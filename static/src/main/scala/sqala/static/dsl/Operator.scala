package sqala.static.dsl

import sqala.metadata.{SqlBoolean, SqlNumber, SqlString}

import scala.annotation.{compileTimeOnly, targetName}

extension [A](self: A)
    /**
     * Type-safe equality comparison.
     *
     * {{{
     * from[User].filter(u => u.id == 1)
     * }}}
     */
    @targetName("equal")
    @compileTimeOnly("Method `===` can only be used at compile time.")
    def ===[B](that: B)(using relation: Relation[A, B]): relation.R =
        throw new CompileTimeOnlyError("===")

    /**
     * Type-safe inequality comparison.
     *
     * {{{
     * from[User].filter(u => u.id <> 1)
     * }}}
     */
    @targetName("notEqual")
    @compileTimeOnly("Method `<>` can only be used at compile time.")
    def <>[B](that: B)(using relation: Relation[A, B]): relation.R =
        throw new CompileTimeOnlyError("<>")

    /**
     * Type-safe null-safe equality comparison.
     *
     * {{{
     * from[User].filter(u => u.name <=> Option.empty[String])
     * }}}
     */
    @targetName("eqIgnoreNulls")
    @compileTimeOnly("Method `<=>` can only be used at compile time.")
    def <=>[B](that: B)(using CanCompare[A, B]): Boolean =
        throw new CompileTimeOnlyError("<=>")

    /**
     * Type-safe greater-than comparison.
     *
     * {{{
     * from[User].filter(u => u.age > 18)
     * }}}
     */
    @targetName("gt")
    @compileTimeOnly("Method `>` can only be used at compile time.")
    def >[B](that: B)(using relation: Relation[A, B]): relation.R =
        throw new CompileTimeOnlyError(">")

    /**
     * Type-safe greater-than-or-equal comparison.
     *
     * {{{
     * from[User].filter(u => u.age >= 18)
     * }}}
     */
    @targetName("ge")
    @compileTimeOnly("Method `>=` can only be used at compile time.")
    def >=[B](that: B)(using relation: Relation[A, B]): relation.R =
        throw new CompileTimeOnlyError(">=")

    /**
     * Type-safe less-than comparison.
     *
     * {{{
     * from[User].filter(u => u.age < 60)
     * }}}
     */
    @targetName("lt")
    @compileTimeOnly("Method `<` can only be used at compile time.")
    def <[B](that: B)(using relation: Relation[A, B]): relation.R =
        throw new CompileTimeOnlyError("<")

    /**
     * Type-safe less-than-or-equal comparison.
     *
     * {{{
     * from[User].filter(u => u.age <= 60)
     * }}}
     */
    @targetName("le")
    @compileTimeOnly("Method `<=` can only be used at compile time.")
    def <=[B](that: B)(using relation: Relation[A, B]): relation.R =
        throw new CompileTimeOnlyError("<=")

    /**
     * Type-safe `IN` membership test.
     *
     * {{{
     * from[User].filter(u => u.id.in(List(1, 2, 3)))
     * }}}
     */
    @compileTimeOnly("Method `in` can only be used at compile time.")
    def in[B](that: B)(using in: In[A, B]): in.R =
        throw new CompileTimeOnlyError("in")

    /**
     * Type-safe `BETWEEN` range test.
     *
     * {{{
     * from[User].filter(u => u.age.between(18, 30))
     * }}}
     */
    @compileTimeOnly("Method `between` can only be used at compile time.")
    def between[S, E](start: S, end: E)(using
        startRelation: Relation[A, S],
        endRelation: Relation[A, E],
        result: Relation[startRelation.R, endRelation.R]
    ): result.R =
        throw new CompileTimeOnlyError("between")


    /**
     * Type-safe addition.
     *
     * For string operands, including `Option[String]` on either side,
     * this maps to SQL string concatenation (`||`) instead of arithmetic
     * addition.
     *
     * {{{
     * from[User].map(u => u.age + 1)
     * from[User].map(u => u.name + "!")
     * }}}
     */
    @targetName("plus")
    @compileTimeOnly("Method `+` can only be used at compile time.")
    def +[B](that: B)(using plus: Plus[A, B]): plus.R =
        throw new CompileTimeOnlyError("+")

    /**
     * Type-safe string concatenation. Maps to SQL `||`.
     *
     * {{{
     * from[User].map(u => u.name ++ "!")
     * }}}
     */
    @targetName("concat")
    @compileTimeOnly("Method `++` can only be used at compile time.")
    def ++[B](that: B)(using
        leftString: SqlString[A],
        rightString: SqlString[B],
        result: Return[A, B]
    ): result.R =
        throw new CompileTimeOnlyError("++")

    /**
     * Type-safe subtraction.
     *
     * {{{
     * from[User].map(u => u.age - 1)
     * }}}
     */
    @targetName("minus")
    @compileTimeOnly("Method `-` can only be used at compile time.")
    def -[B](that: B)(using minus: Minus[A, B]): minus.R =
        throw new CompileTimeOnlyError("-")

    /**
     * Type-safe multiplication.
     *
     * {{{
     * from[User].map(u => u.age * 2)
     * }}}
     */
    @targetName("times")
    @compileTimeOnly("Method `*` can only be used at compile time.")
    def *[B](that: B)(using
        leftNumber: SqlNumber[A],
        rightNumber: SqlNumber[B],
        result: Return[A, B]
    ): result.R =
        throw new CompileTimeOnlyError("*")

    /**
     * Type-safe division.
     *
     * {{{
     * from[User].map(u => u.age / 2)
     * }}}
     */
    @targetName("div")
    @compileTimeOnly("Method `/` can only be used at compile time.")
    def /[B](that: B)(using
        leftNumber: SqlNumber[A],
        rightNumber: SqlNumber[B],
        result: Return[A, B]
    ): result.R =
        throw new CompileTimeOnlyError("/")

    /**
     * Type-safe modulo.
     *
     * {{{
     * from[User].map(u => u.age % 2)
     * }}}
     */
    @targetName("mod")
    @compileTimeOnly("Method `%` can only be used at compile time.")
    def %[B](that: B)(using
        leftNumber: SqlNumber[A],
        rightNumber: SqlNumber[B],
        result: Return[A, B]
    ): result.R =
        throw new CompileTimeOnlyError("%")

    /**
     * Unary plus.
     *
     * {{{
     * from[User].map(u => +u.age)
     * }}}
     */
    @targetName("positive")
    @compileTimeOnly("Method unary `+` can only be used at compile time.")
    def unary_+(using SqlNumber[A]): A =
        throw new CompileTimeOnlyError("unary_+")

    /**
     * Unary minus.
     *
     * {{{
     * from[User].map(u => -u.age)
     * }}}
     */
    @targetName("negative")
    @compileTimeOnly("Method unary `-` can only be used at compile time.")
    def unary_-(using SqlNumber[A]): A =
        throw new CompileTimeOnlyError("unary_-")

    /**
     * Logical AND.
     *
     * {{{
     * from[User].filter(u => (u.age > 18) && (u.age < 60))
     * }}}
     */
    @targetName("and")
    @compileTimeOnly("Method `&&` can only be used at compile time.")
    def &&[B](that: B)(using
        leftBoolean: SqlBoolean[A],
        rightBoolean: SqlBoolean[B],
        result: Relation[A, B]
    ): result.R =
        throw new CompileTimeOnlyError("&&")

    /**
     * Logical OR.
     *
     * {{{
     * from[User].filter(u => (u.age < 18) || (u.age > 60))
     * }}}
     */
    @targetName("or")
    @compileTimeOnly("Method `||` can only be used at compile time.")
    def ||[B](that: B)(using
        leftBoolean: SqlBoolean[A],
        rightBoolean: SqlBoolean[B],
        result: Relation[A, B]
    ): result.R =
        throw new CompileTimeOnlyError("||")

    /**
     * Logical NOT.
     *
     * {{{
     * from[User].filter(u => !(u.age > 18))
     * }}}
     */
    @targetName("not")
    @compileTimeOnly("Method unary `!` can only be used at compile time.")
    def unary_!(using SqlBoolean[A]): A =
        throw new CompileTimeOnlyError("unary_!")

    /**
     * Type-safe `LIKE` pattern matching.
     *
     * {{{
     * from[Post].filter(p => p.title.like("%Scala%"))
     * }}}
     */
    @compileTimeOnly("Method `like` can only be used at compile time.")
    def like[B](that: B)(using
        leftString: SqlString[A],
        rightString: SqlString[B],
        result: Relation[A, B]
    ): result.R =
        throw new CompileTimeOnlyError("like")

    /**
     * Type-safe substring containment test.
     *
     * The pattern argument may be a string value or a string SQL expression.
     *
     * {{{
     * from[Post].filter(p => p.title.contains("Scala"))
     * from[Post].filter(p => p.title.contains(p.channelName))
     * }}}
     */
    @compileTimeOnly("Method `contains` can only be used at compile time.")
    def contains[B](value: B)(using
        leftString: SqlString[A],
        rightString: SqlString[B],
        result: Relation[A, B]
    ): result.R =
        throw new CompileTimeOnlyError("contains")

    /**
     * Type-safe prefix test.
     *
     * The pattern argument may be a string value or a string SQL expression.
     *
     * {{{
     * from[Post].filter(p => p.title.startsWith("Scala"))
     * from[Post].filter(p => p.title.startsWith(p.channelName))
     * }}}
     */
    @compileTimeOnly("Method `startsWith` can only be used at compile time.")
    def startsWith[B](value: B)(using
        leftString: SqlString[A],
        rightString: SqlString[B],
        result: Relation[A, B]
    ): result.R =
        throw new CompileTimeOnlyError("startsWith")

    /**
     * Type-safe suffix test.
     *
     * The pattern argument may be a string value or a string SQL expression.
     *
     * {{{
     * from[Post].filter(p => p.title.endsWith("SQL"))
     * from[Post].filter(p => p.title.endsWith(p.channelName))
     * }}}
     */
    @compileTimeOnly("Method `endsWith` can only be used at compile time.")
    def endsWith[B](value: B)(using
        leftString: SqlString[A],
        rightString: SqlString[B],
        result: Relation[A, B]
    ): result.R =
        throw new CompileTimeOnlyError("endsWith")

    /**
     * Converts a string expression to lower case. Maps to SQL `LOWER(expr)`.
     *
     * {{{
     * from[User].map(u => u.name.toLowerCase)
     * }}}
     */
    @compileTimeOnly("Method `toLowerCase` can only be used at compile time.")
    def toLowerCase(using SqlString[A]): A =
        throw new CompileTimeOnlyError("toLowerCase")

    /**
     * Converts a string expression to upper case. Maps to SQL `UPPER(expr)`.
     *
     * {{{
     * from[User].map(u => u.name.toUpperCase)
     * }}}
     */
    @compileTimeOnly("Method `toUpperCase` can only be used at compile time.")
    def toUpperCase(using SqlString[A]): A =
        throw new CompileTimeOnlyError("toUpperCase")

    /**
     * Trims leading and trailing spaces from a string expression. Maps to
     * SQL `TRIM(expr)`.
     *
     * {{{
     * from[User].map(u => u.name.trim)
     * }}}
     */
    @compileTimeOnly("Method `trim` can only be used at compile time.")
    def trim(using SqlString[A]): A =
        throw new CompileTimeOnlyError("trim")

    /**
     * Returns the character length of a string expression. Maps to SQL
     * `CHAR_LENGTH(expr)`.
     *
     * {{{
     * from[User].map(u => u.name.length)
     * }}}
     */
    @compileTimeOnly("Method `length` can only be used at compile time.")
    def length(using SqlString[A]): Option[Int] =
        throw new CompileTimeOnlyError("length")

    /**
     * Ascending sort order.
     *
     * {{{
     * from[User].sortBy(u => u.age.asc)
     * }}}
     */
    @compileTimeOnly("Method `asc` can only be used at compile time.")
    def asc: A =
        throw new CompileTimeOnlyError("asc")

    /**
     * Ascending sort order with nulls first.
     *
     * {{{
     * from[User].sortBy(u => u.age.ascNullsFirst)
     * }}}
     */
    @compileTimeOnly("Method `ascNullsFirst` can only be used at compile time.")
    def ascNullsFirst: A =
        throw new CompileTimeOnlyError("ascNullsFirst")

    /**
     * Ascending sort order with nulls last.
     *
     * {{{
     * from[User].sortBy(u => u.age.ascNullsLast)
     * }}}
     */
    @compileTimeOnly("Method `ascNullsLast` can only be used at compile time.")
    def ascNullsLast: A =
        throw new CompileTimeOnlyError("ascNullsLast")

    /**
     * Descending sort order.
     *
     * {{{
     * from[User].sortBy(u => u.age.desc)
     * }}}
     */
    @compileTimeOnly("Method `desc` can only be used at compile time.")
    def desc: A =
        throw new CompileTimeOnlyError("desc")

    /**
     * Descending sort order with nulls first.
     *
     * {{{
     * from[User].sortBy(u => u.age.descNullsFirst)
     * }}}
     */
    @compileTimeOnly("Method `descNullsFirst` can only be used at compile time.")
    def descNullsFirst: A =
        throw new CompileTimeOnlyError("descNullsFirst")

    /**
     * Descending sort order with nulls last.
     *
     * {{{
     * from[User].sortBy(u => u.age.descNullsLast)
     * }}}
     */
    @compileTimeOnly("Method `descNullsLast` can only be used at compile time.")
    def descNullsLast: A =
        throw new CompileTimeOnlyError("descNullsLast")


extension [A, B](self: (A, B))
    /**
     * Temporal `OVERLAPS` test.
     *
     * {{{
     * from[Reservation].filter(r => r.period.overlaps((start, end)))
     * }}}
     */
    @compileTimeOnly("Method `overlaps` can only be used at compile time.")
    def overlaps[C, D](that: (C, D))(using
        left: Relation[A, B],
        right: Relation[C, D],
        result: Relation[left.R, right.R]
    ): result.R =
        throw new CompileTimeOnlyError("overlaps")