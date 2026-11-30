package sqala.static.ext.dsl

import sqala.ast.expr.*
import sqala.ir.{IrExpr, IrJsonObjectItem, IrJsonPassingItem}
import sqala.metadata.{AsSqlExpr, Json, SqlJson, SqlString}
import sqala.static.dsl.*

import scala.annotation.{implicitAmbiguous, implicitNotFound}
import scala.util.NotGiven

/**
 * Serializes a JSON expression as a string expression. Maps to `JSON_SERIALIZE(expr)`.
 *
 * {{{
 * from(Log).map(l => jsonSerialize(json(l.data)))
 * }}}
 */
def jsonSerialize[A, CL <: Int](x: A)(using
    qc: QueryContext[CL],
    a: AsExpr[A, CL],
    s: ValidateArgType[SqlJson, a.R, "json"],
    kt: KindToTuple[a.K]
): Expr[Option[String], Composite[kt.R]] =
    Expr(
        IrExpr.JsonSerializeFunc(
            a.asExpr(x).expr
        )
    )

/**
 * Parses a string expression as a JSON expression. Maps to `JSON(expr)`.
 *
 * {{{
 * from(Log).map(l => json(l.data))
 * }}}
 */
def json[A, CL <: Int](x: A)(using
    qc: QueryContext[CL],
    a: AsExpr[A, CL],
    s: ValidateArgType[SqlString, a.R, "string"],
    kt: KindToTuple[a.K]
): Expr[Option[Json], Composite[kt.R]] =
    Expr(
        IrExpr.JsonParseFunc(
            a.asExpr(x).expr
        )
    )

/**
 * Intermediate builder for `jsonValue` with an explicit `RETURNING`
 * type, constructed by `jsonValue[T]`.
 */
final class JsonValuePart[T](private[sqala] val sqlType: SqlType):
    /**
     * Extracts a scalar JSON value at a path, returning it as `T`.
     * Maps to `JSON_VALUE(expr, path RETURNING T)`.
     *
     * {{{
     * from(Log).map(l => jsonValue[Int](json(l.data), "$.age"))
     * }}}
     */
    def apply[A, CL <: Int, PK <: Tuple, E, ER](
        x: A,
        path: String,
        passing: PK = EmptyTuple,
        onEmpty: E = unsetOnEmpty,
        onError: ER = unsetOnError
    )(using
        qc: QueryContext[CL],
        a: AsExpr[A, CL],
        j: ValidateArgType[SqlJson, a.R, "json"],
        kt: KindToTuple[a.K],
        ce: CanInJsonValueEmpty[T, E],
        cr: CanInJsonValueError[T, ER],
        pp: AsJsonPassing[PK],
        pc: CombineKindTuple[kt.R, pp.KS],
        to: ToOption[Expr[T, Composite[pc.R]]]
    ): to.R =
        to.toOption(
            Expr(
                IrExpr.JsonValueFunc(
                    a.asExpr(x).expr,
                    path.asInlinedExpr.expr,
                    pp.asPassingItems(passing),
                    Some(SqlJsonOutput(sqlType, None)),
                    ce.convert(onEmpty),
                    cr.convert(onError)
                )
            )
        )

/**
 * Extracts a scalar JSON value at a path, returning it as `T` via a
 * `RETURNING` clause. Maps to `JSON_VALUE(expr, path RETURNING T)`.
 *
 * {{{
 * from(Log).map(l => jsonValue[Int](json(l.data), "$.age"))
 * }}}
 */
def jsonValue[T](using a: AsSqlExpr[T]): JsonValuePart[T] =
    JsonValuePart(a.sqlType)

/**
 * Extracts a scalar JSON value at a path. Maps to
 * `JSON_VALUE(expr, path)`.
 *
 * {{{
 * from(Log).map(l => jsonValue(json(l.data), "$.name"))
 * }}}
 */
def jsonValue[A, CL <: Int, PK <: Tuple, E, ER](
    x: A,
    path: String,
    passing: PK = EmptyTuple,
    onEmpty: E = unsetOnEmpty,
    onError: ER = unsetOnError
)(using
    qc: QueryContext[CL],
    a: AsExpr[A, CL],
    j: ValidateArgType[SqlJson, a.R, "json"],
    kt: KindToTuple[a.K],
    ce: CanInJsonValueEmpty[String, E],
    cr: CanInJsonValueError[String, ER],
    pp: AsJsonPassing[PK],
    pc: CombineKindTuple[kt.R, pp.KS]
): Expr[Option[String], Composite[pc.R]] =
    Expr(
        IrExpr.JsonValueFunc(
            a.asExpr(x).expr,
            path.asInlinedExpr.expr,
            pp.asPassingItems(passing),
            None,
            ce.convert(onEmpty),
            cr.convert(onError)
        )
    )

/**
 * Extracts a JSON object or array at a path. Maps to
 * `JSON_QUERY(expr, path)`.
 *
 * {{{
 * from(Log).map(l => jsonQuery(json(l.data), "$.items"))
 * }}}
 */
def jsonQuery[A, CL <: Int, PK <: Tuple, E, ER](
    x: A,
    path: String,
    passing: PK = EmptyTuple,
    wrapper: Option[SqlJsonQueryWrapperBehavior] = None,
    quotes: Option[SqlJsonQueryQuotesBehavior] = None,
    onEmpty: E = unsetOnEmpty,
    onError: ER = unsetOnError
)(using
    qc: QueryContext[CL],
    a: AsExpr[A, CL],
    j: ValidateArgType[SqlJson, a.R, "json"],
    kt: KindToTuple[a.K],
    ce: CanInJsonQueryEmpty[E],
    cr: CanInJsonQueryError[ER],
    pp: AsJsonPassing[PK],
    pc: CombineKindTuple[kt.R, pp.KS]
): Expr[Option[Json], Composite[pc.R]] =
    Expr(
        IrExpr.JsonQueryFunc(
            a.asExpr(x).expr,
            path.asInlinedExpr.expr,
            pp.asPassingItems(passing),
            wrapper,
            quotes,
            ce.convert(onEmpty),
            cr.convert(onError)
        )
    )

/**
 * Tests whether a JSON path exists. Maps to `JSON_EXISTS(expr, path)`.
 *
 * {{{
 * from(Log).filter(l => jsonExists(json(l.data), "$.name"))
 * }}}
 */
def jsonExists[A, CL <: Int, PK <: Tuple, ER](
    x: A,
    path: String,
    passing: PK = EmptyTuple,
    onError: ER = unsetOnError
)(using
    qc: QueryContext[CL],
    a: AsExpr[A, CL],
    j: ValidateArgType[SqlJson, a.R, "json"],
    kt: KindToTuple[a.K],
    cr: CanInJsonExistsError[ER],
    pp: AsJsonPassing[PK],
    pc: CombineKindTuple[kt.R, pp.KS]
): Expr[Option[Boolean], Composite[pc.R]] =
    Expr(
        IrExpr.JsonExistsFunc(
            a.asExpr(x).expr,
            path.asInlinedExpr.expr,
            pp.asPassingItems(passing),
            cr.convert(onError)
        )
    )

/**
 * A key and value pair for `jsonObject`.
 */
final class JsonObjectPair[KS <: Tuple](private[sqala] val key: IrExpr, private[sqala] val value: IrExpr)

/**
 * Converts key and value pairs into the argument list for
 * `jsonObject`.
 */
@implicitAmbiguous("This value cannot be converted to a JSON object member.")
@implicitNotFound("This value cannot be converted to a JSON object member.")
trait AsJsonObject[T]:
    /**
     * The combined kind tuple of the key and value pairs.
     */
    type KS <: Tuple

    /**
     * Converts the value to a list of `JsonObjectPair`.
     */
    def asJsonObjects(x: T): List[JsonObjectPair[?]]

object AsJsonObject:
    type Aux[T, OKS <: Tuple] = AsJsonObject[T]:
        type KS = OKS

    given pair[K, V, CL <: Int](using
        qc: QueryContext[CL],
        knt: NotGiven[K <:< Tuple],
        vnt: NotGiven[V <:< Tuple],
        ak: AsExpr[K, CL],
        av: AsExpr[V, CL],
        ask: ValidateArgType[AsSqlExpr, ak.R, "scalar"],
        asv: ValidateArgType[AsSqlExpr, av.R, "scalar"],
        ktk: KindToTuple[ak.K],
        ktv: KindToTuple[av.K],
        c: CombineKindTuple[ktk.R, ktv.R]
    ): Aux[(K, V), c.R] =
        new AsJsonObject[(K, V)]:
            type KS = c.R

            def asJsonObjects(x: (K, V)): List[JsonObjectPair[?]] =
                JsonObjectPair(ak.asExpr(x._1).expr, av.asExpr(x._2).expr) :: Nil

    given tuple[HK, HV, T <: Tuple](using
        h: AsJsonObject[(HK, HV)],
        t: AsJsonObject[T],
        c: CombineKindTuple[h.KS, t.KS]
    ): Aux[(HK, HV) *: T, c.R] =
        new AsJsonObject[(HK, HV) *: T]:
            type KS = c.R

            def asJsonObjects(x: (HK, HV) *: T): List[JsonObjectPair[?]] =
                h.asJsonObjects(x.head) ++ t.asJsonObjects(x.tail)

    given tuple1[HK, HV](using
        h: AsJsonObject[(HK, HV)]
    ): Aux[(HK, HV) *: EmptyTuple, h.KS] =
        new AsJsonObject[(HK, HV) *: EmptyTuple]:
            type KS = h.KS

            def asJsonObjects(x: (HK, HV) *: EmptyTuple): List[JsonObjectPair[?]] =
                h.asJsonObjects(x.head)

/**
 * Converts expression and alias pairs into the `passing` argument list
 * of a JSON path expression.
 */
@implicitAmbiguous("This value cannot be converted to a JSON passing argument.")
@implicitNotFound("This value cannot be converted to a JSON passing argument.")
trait AsJsonPassing[T]:
    /**
     * The combined kind tuple of the passing expressions.
     */
    type KS <: Tuple

    /**
     * Converts the value to a list of `IrJsonPassingItem`.
     */
    def asPassingItems(x: T): List[IrJsonPassingItem]

object AsJsonPassing:
    type Aux[T, OKS <: Tuple] = AsJsonPassing[T]:
        type KS = OKS

    given pair[A, CL <: Int](using
        qc: QueryContext[CL],
        ant: NotGiven[A <:< Tuple],
        a: AsExpr[A, CL],
        kt: KindToTuple[a.K]
    ): Aux[(A, String), kt.R] =
        new AsJsonPassing[(A, String)]:
            type KS = kt.R

            def asPassingItems(x: (A, String)): List[IrJsonPassingItem] =
                IrJsonPassingItem(a.asExpr(x._1).expr, x._2) :: Nil

    given tuple[HA, T <: Tuple](using
        h: AsJsonPassing[(HA, String)],
        t: AsJsonPassing[T],
        c: CombineKindTuple[h.KS, t.KS]
    ): Aux[(HA, String) *: T, c.R] =
        new AsJsonPassing[(HA, String) *: T]:
            type KS = c.R

            def asPassingItems(x: (HA, String) *: T): List[IrJsonPassingItem] =
                h.asPassingItems(x.head) ++ t.asPassingItems(x.tail)

    given emptyTuple: Aux[EmptyTuple, EmptyTuple] =
        new AsJsonPassing[EmptyTuple]:
            type KS = EmptyTuple

            def asPassingItems(x: EmptyTuple): List[IrJsonPassingItem] =
                Nil

/**
 * Constructs a JSON object from key and value pairs. Maps to
 * `JSON_OBJECT(key VALUE value, ...)`.
 *
 * {{{
 * from(Post).map(p => jsonObject((p.id, p.title)))
 * }}}
 */
def jsonObject[T, CL <: Int](
    items: T,
    onNull: Option[SqlJsonNullConstructor] = None
)(using
    qc: QueryContext[CL],
    j: AsJsonObject[T]
): Expr[Option[Json], Composite[j.KS]] =
    Expr(
        IrExpr.JsonObjectFunc(
            j.asJsonObjects(items).map(i => IrJsonObjectItem(i.key, i.value)),
            onNull
        )
    )

/**
 * Constructs a JSON array from elements. Maps to
 * `JSON_ARRAY(expr, ...)`.
 *
 * {{{
 * from(Post).map(p => jsonArray(p.id, p.title))
 * }}}
 */
def jsonArray[A, CL <: Int](
    items: A,
    onNull: Option[SqlJsonNullConstructor] = None
)(using
    qc: QueryContext[CL],
    a: AsExpr[A, CL],
    kt: KindToTuple[a.K]
): Expr[Option[Json], Composite[kt.R]] =
    Expr(
        IrExpr.JsonArrayFunc(
            a.asExprs(items).map(i => i.expr).toList,
            onNull
        )
    )

/**
 * Aggregates key and value pairs into a JSON object. Maps to
 * `JSON_OBJECTAGG(key VALUE value)`. Aggregate functions, window
 * functions, and other expressions not allowed in aggregate calls
 * are rejected at compile time.
 *
 * {{{
 * from(Post).groupBy(p => p.authorId).map((g, p) => jsonObjectAgg(p.id -> p.title))
 * }}}
 */
def jsonObjectAgg[K, V, CL <: Int](
    pair: (K, V),
    onNull: Option[SqlJsonNullConstructor] = None
)(using
    qc: QueryContext[CL],
    knt: NotGiven[K <:< Tuple],
    vnt: NotGiven[V <:< Tuple],
    ak: AsExpr[K, CL],
    av: AsExpr[V, CL],
    ask: ValidateArgType[AsSqlExpr, ak.R, "scalar"],
    asv: ValidateArgType[AsSqlExpr, av.R, "scalar"],
    ktk: KindToTuple[ak.K],
    ktv: KindToTuple[av.K],
    c: CombineKindTuple[ktk.R, ktv.R],
    i: CanInAgg[c.R, CL]
): AggExpr[Option[Json], c.R] =
    val key = ak.asExpr(pair._1).expr
    val value = av.asExpr(pair._2).expr
    AggExpr(
        IrExpr.JsonObjectAggFunc(
            IrJsonObjectItem(key, value),
            onNull,
            None
        )
    )

/**
 * Aggregates values into a JSON array, ordering the elements with a sort
 * specification. Maps to `JSON_ARRAYAGG(expr ORDER BY ...)`. Aggregate
 * functions, window functions, and other expressions not allowed in
 * aggregate calls are rejected at compile time, including the sort
 * expression.
 *
 * {{{
 * from(Post).groupBy(p => p.authorId).map((g, p) => jsonArrayAgg(p.title, p.id.desc))
 * }}}
 */
def jsonArrayAgg[A, ST, SK <: ExprKind, CL <: Int](
    x: A,
    sortBy: Sort[ST, SK],
    onNull: Option[SqlJsonNullConstructor] = None
)(using
    qc: QueryContext[CL],
    a: AsExpr[A, CL],
    as: ValidateArgType[AsSqlExpr, a.R, "scalar"],
    kt: KindToTuple[a.K],
    ktw: KindToTuple[SK],
    i: CanInAgg[kt.R, CL],
    is: CanInAgg[ktw.R, CL],
    c: CombineKindTuple[kt.R, ktw.R]
): AggExpr[Option[Json], c.R] =
    AggExpr(
        IrExpr.JsonArrayAggFunc(
            a.asExpr(x).expr,
            sortBy.ordering :: Nil,
            onNull,
            None
        )
    )