package sqala.static.dsl

import sqala.ast.order.SqlOrdering
import sqala.ir.IrOrderingItem
import sqala.metadata.AsSqlExpr

import scala.annotation.{implicitAmbiguous, implicitNotFound}
import scala.util.NotGiven

/**
 * Lifts values and expressions for `sortBy` before `map`. `CL` is
 * the current query context level.
 */
@implicitAmbiguous("This value cannot be converted to a sort expression.")
@implicitNotFound("This value cannot be converted to a sort expression.")
trait AsTableSortItem[T, CL <: Int]:
    /**
     * The expression kind tuple of the sort item.
     */
    type KS <: Tuple

    /**
     * Converts the value to a `Sort`.
     */
    def asSort(x: T): Sort[?, ?]

object AsTableSortItem:
    type Aux[T, CL <: Int, OKS <: Tuple] = AsTableSortItem[T, CL]:
        type KS = OKS

    given expr[T, CL <: Int](using
        a: AsExpr[T, CL],
        as: ValidateArgType[AsSqlExpr, a.R, "scalar"],
        kt: KindToTuple[a.K],
        i: CanInTableSortBy[kt.R],
        nv: SortByNotAllowedValue[a.K]
    ): Aux[T, CL, kt.R] =
        new AsTableSortItem[T, CL]:
            type KS = kt.R

            def asSort(x: T): Sort[?, ?] =
                Sort(IrOrderingItem(a.asExpr(x).expr, SqlOrdering.Asc, None))

    given sort[T, EK <: ExprKind, CL <: Int](using
        as: ValidateArgType[AsSqlExpr, T, "scalar"],
        kt: KindToTuple[EK],
        i: CanInTableSortBy[kt.R],
        nv: SortByNotAllowedValue[EK]
    ): Aux[Sort[T, EK], CL, kt.R] =
        new AsTableSortItem[Sort[T, EK], CL]:
            type KS = kt.R

            def asSort(x: Sort[T, EK]): Sort[?, ?] =
                x

/**
 * Collects sort items for `sortBy` before `map`. `CL` is the
 * current query context level.
 */
@implicitAmbiguous("This value cannot be converted to a sort expression.")
@implicitNotFound("This value cannot be converted to a sort expression.")
trait AsTableSort[T, CL <: Int]:
    /**
     * The combined kind tuple of the sort clause.
     */
    type KS <: Tuple

    /**
     * Converts the value to a list of `Sort` values.
     */
    def asSorts(x: T): List[Sort[?, ?]]

object AsTableSort:
    type Aux[T, CL <: Int, OKS <: Tuple] = AsTableSort[T, CL]:
        type KS = OKS

    given item[T, CL <: Int](using a: AsTableSortItem[T, CL]): Aux[T, CL, a.KS] =
        new AsTableSort[T, CL]:
            type KS = a.KS

            def asSorts(x: T): List[Sort[?, ?]] =
                a.asSort(x) :: Nil

    given tuple[H, T <: Tuple, CL <: Int](using
        h: AsTableSortItem[H, CL],
        t: AsTableSort[T, CL],
        c: CombineKindTuple[h.KS, t.KS]
    ): Aux[H *: T, CL, c.R] =
        new AsTableSort[H *: T, CL]:
            type KS = c.R

            def asSorts(x: H *: T): List[Sort[?, ?]] =
                h.asSort(x.head) :: t.asSorts(x.tail)

    given tuple1[H, CL <: Int](using
        h: AsTableSortItem[H, CL],
        c: CombineKindTuple[h.KS, EmptyTuple]
    ): Aux[H *: EmptyTuple, CL, c.R] =
        new AsTableSort[H *: EmptyTuple, CL]:
            type KS = c.R

            def asSorts(x: H *: EmptyTuple): List[Sort[?, ?]] =
                h.asSort(x.head) :: Nil

/**
 * Lifts values and expressions for `sortBy` after `map`. `CL` is
 * the current query context level.
 */
@implicitAmbiguous("This value cannot be converted to a sort expression.")
@implicitNotFound("This value cannot be converted to a sort expression.")
trait AsSortItem[T, CL <: Int]:
    /**
     * The expression kind tuple of the sort item.
     */
    type KS <: Tuple

    /**
     * Converts the value to a `Sort`.
     */
    def asSort(x: T): Sort[?, ?]

object AsSortItem:
    type Aux[T, CL <: Int, OKS <: Tuple] = AsSortItem[T, CL]:
        type KS = OKS

    given expr[T, CL <: Int](using
        a: AsExpr[T, CL],
        as: ValidateArgType[AsSqlExpr, a.R, "scalar"],
        kt: KindToTuple[a.K],
        nv: SortByNotAllowedValue[a.K]
    ): Aux[T, CL, kt.R] =
        new AsSortItem[T, CL]:
            type KS = kt.R

            def asSort(x: T): Sort[?, ?] =
                Sort(IrOrderingItem(a.asExpr(x).expr, SqlOrdering.Asc, None))

    given sort[T, EK <: ExprKind, CL <: Int](using
        as: ValidateArgType[AsSqlExpr, T, "scalar"],
        kt: KindToTuple[EK],
        nv: SortByNotAllowedValue[EK]
    ): Aux[Sort[T, EK], CL, kt.R] =
        new AsSortItem[Sort[T, EK], CL]:
            type KS = kt.R

            def asSort(x: Sort[T, EK]): Sort[?, ?] =
                x

/**
 * Collects sort items for `sortBy` after `map`. `PKS` is the
 * projection kind tuple. `CL` is the current query context level.
 */
@implicitAmbiguous("This value cannot be converted to a sort expression.")
@implicitNotFound("This value cannot be converted to a sort expression.")
trait AsSort[T, S <: QuerySize, PKS <: Tuple, CL <: Int]:
    /**
     * The query size after sorting.
     */
    type R <: QuerySize

    /**
     * The combined kind tuple of the sort clause.
     */
    type KS <: Tuple

    /**
     * Converts the value to a list of `Sort` values.
     */
    def asSorts(x: T): List[Sort[?, ?]]

object AsSort:
    type Aux[T, S <: QuerySize, PKS <: Tuple, CL <: Int, O <: QuerySize, OKS <: Tuple] = AsSort[T, S, PKS, CL]:
        type R = O

        type KS = OKS

    given item[T, S <: QuerySize, PKS <: Tuple, CL <: Int](using
        a: AsSortItem[T, CL],
        i: CanInSortBy[S, PKS, a.KS, CL]
    ): Aux[T, S, PKS, CL, i.R, a.KS] =
        new AsSort[T, S, PKS, CL]:
            type R = i.R

            type KS = a.KS

            def asSorts(x: T): List[Sort[?, ?]] =
                a.asSort(x) :: Nil

    given tuple[H, T <: Tuple, S <: QuerySize, PKS <: Tuple, CL <: Int](using
        h: AsSortItem[H, CL],
        t: AsSort[T, S, PKS, CL],
        c: CombineKindTuple[h.KS, t.KS],
        i: CanInSortBy[S, PKS, c.R, CL]
    ): Aux[H *: T, S, PKS, CL, i.R, c.R] =
        new AsSort[H *: T, S, PKS, CL]:
            type R = i.R

            type KS = c.R

            def asSorts(x: H *: T): List[Sort[?, ?]] =
                h.asSort(x.head) :: t.asSorts(x.tail)

    given tuple1[H, S <: QuerySize, PKS <: Tuple, CL <: Int](using
        h: AsSortItem[H, CL],
        c: CombineKindTuple[h.KS, EmptyTuple],
        i: CanInSortBy[S, PKS, c.R, CL]
    ): Aux[H *: EmptyTuple, S, PKS, CL, i.R, c.R] =
        new AsSort[H *: EmptyTuple, S, PKS, CL]:
            type R = i.R

            type KS = c.R

            def asSorts(x: H *: EmptyTuple): List[Sort[?, ?]] =
                h.asSort(x.head) :: Nil

/**
 * Lifts column expressions for `sortBy` on a set query. `CL` is
 * the current query context level.
 */
@implicitAmbiguous("This value cannot be converted to a sort expression.")
@implicitNotFound("This value cannot be converted to a sort expression.")
trait AsSetSortItem[T, CL <: Int]:
    /**
     * Converts the value to a `Sort`.
     */
    def asSort(x: T): Sort[?, ?]

object AsSetSortItem:
    given expr[T, CL <: Int](using
        a: AsExpr[T, CL],
        as: ValidateArgType[AsSqlExpr, a.R, "scalar"],
        i: CanInSetSortBy[a.K, CL]
    ): AsSetSortItem[T, CL] with
        def asSort(x: T): Sort[?, ?] =
            Sort(IrOrderingItem(a.asExpr(x).expr, SqlOrdering.Asc, None))

    given sort[T, EK <: ExprKind, CL <: Int](using
        as: ValidateArgType[AsSqlExpr, T, "scalar"],
        i: CanInSetSortBy[EK, CL]
    ): AsSetSortItem[Sort[T, EK], CL] with
        def asSort(x: Sort[T, EK]): Sort[?, ?] =
            x

/**
 * Collects sort items for `sortBy` on a set query. `CL` is the
 * current query context level.
 */
@implicitAmbiguous("This value cannot be converted to a sort expression.")
@implicitNotFound("This value cannot be converted to a sort expression.")
trait AsSetSort[T, CL <: Int]:
    /**
     * Converts the value to a list of `Sort` values.
     */
    def asSorts(x: T): List[Sort[?, ?]]

object AsSetSort:
    given item[T, CL <: Int](using a: AsSetSortItem[T, CL]): AsSetSort[T, CL] with
        def asSorts(x: T): List[Sort[?, ?]] =
            a.asSort(x) :: Nil

    given tuple[H, T <: Tuple, CL <: Int](using
        h: AsSetSortItem[H, CL],
        t: AsSetSort[T, CL]
    ): AsSetSort[H *: T, CL] with
        def asSorts(x: H *: T): List[Sort[?, ?]] =
            h.asSort(x.head) :: t.asSorts(x.tail)

    given tuple1[H, CL <: Int](using
        h: AsSetSortItem[H, CL]
    ): AsSetSort[H *: EmptyTuple, CL] with
        def asSorts(x: H *: EmptyTuple): List[Sort[?, ?]] =
            h.asSort(x.head) :: Nil

/**
 * Lifts values, expressions, and subqueries for `sortBy` after
 * `groupBy`. `CL` is the current query context level.
 */
@implicitAmbiguous("This value cannot be converted to a sort expression.")
@implicitNotFound("This value cannot be converted to a sort expression.")
trait AsGroupedSortItem[T, CL <: Int]:
    /**
     * The expression kind tuple of the sort item.
     */
    type KS <: Tuple

    /**
     * Converts the value to a `Sort`.
     */
    def asSort(x: T): Sort[?, ?]

object AsGroupedSortItem:
    type Aux[T, CL <: Int, OKS <: Tuple] = AsGroupedSortItem[T, CL]:
        type KS = OKS

    given expr[T, CL <: Int](using
        a: AsExpr[T, CL],
        as: ValidateArgType[AsSqlExpr, a.R, "scalar"],
        kt: KindToTuple[a.K],
        i: CanInGroupedSortBy[kt.R],
        nv: SortByNotAllowedValue[a.K]
    ): Aux[T, CL, kt.R] =
        new AsGroupedSortItem[T, CL]:
            type KS = kt.R

            def asSort(x: T): Sort[?, ?] =
                Sort(IrOrderingItem(a.asExpr(x).expr, SqlOrdering.Asc, None))

    given sort[T, EK <: ExprKind, CL <: Int](using
        as: ValidateArgType[AsSqlExpr, T, "scalar"],
        kt: KindToTuple[EK],
        i: CanInGroupedSortBy[kt.R],
        nv: SortByNotAllowedValue[EK]
    ): Aux[Sort[T, EK], CL, kt.R] =
        new AsGroupedSortItem[Sort[T, EK], CL]:
            type KS = kt.R

            def asSort(x: Sort[T, EK]): Sort[?, ?] =
                x

/**
 * Collects sort items for `sortBy` after `groupBy`. `CL` is the
 * current query context level.
 */
@implicitAmbiguous("This value cannot be converted to a sort expression.")
@implicitNotFound("This value cannot be converted to a sort expression.")
trait AsGroupedSort[T, CL <: Int]:
    /**
     * The combined kind tuple of the sort clause.
     */
    type KS <: Tuple

    /**
     * Converts the value to a list of `Sort` values.
     */
    def asSorts(x: T): List[Sort[?, ?]]

object AsGroupedSort:
    type Aux[T, CL <: Int, OKS <: Tuple] = AsGroupedSort[T, CL]:
        type KS = OKS

    given item[T, CL <: Int](using a: AsGroupedSortItem[T, CL]): Aux[T, CL, a.KS] =
        new AsGroupedSort[T, CL]:
            type KS = a.KS

            def asSorts(x: T): List[Sort[?, ?]] =
                a.asSort(x) :: Nil

    given tuple[H, T <: Tuple, CL <: Int](using
        h: AsGroupedSortItem[H, CL],
        t: AsGroupedSort[T, CL],
        c: CombineKindTuple[h.KS, t.KS]
    ): Aux[H *: T, CL, c.R] =
        new AsGroupedSort[H *: T, CL]:
            type KS = c.R

            def asSorts(x: H *: T): List[Sort[?, ?]] =
                h.asSort(x.head) :: t.asSorts(x.tail)

    given tuple1[H, CL <: Int](using
        h: AsGroupedSortItem[H, CL],
        c: CombineKindTuple[h.KS, EmptyTuple]
    ): Aux[H *: EmptyTuple, CL, c.R] =
        new AsGroupedSort[H *: EmptyTuple, CL]:
            type KS = c.R

            def asSorts(x: H *: EmptyTuple): List[Sort[?, ?]] =
                h.asSort(x.head) :: Nil

/**
 * Collects distinct sort items for `sortBy` after `mapDistinct`.
 * `CL` is the current query context level.
 */
@implicitAmbiguous("This value cannot be converted to a sort expression.")
@implicitNotFound("This value cannot be converted to a sort expression.")
trait AsDistinctSortItem[T, CL <: Int]:
    /**
     * Converts the value to a list of `DistinctSort` values.
     */
    def asSort(x: T): Sort[?, ?]

object AsDistinctSortItem:
    given expr[T, EL <: Int, CL <: Int](using
        ValidateArgType[AsSqlExpr, T, "scalar"],
        CanInDistinctSortBy[Expr[T, Distinct[EL]], CL]
    ): AsDistinctSortItem[Expr[T, Distinct[EL]], CL] with
        def asSort(x: Expr[T, Distinct[EL]]): Sort[?, ?] =
            Sort(IrOrderingItem(x.expr, SqlOrdering.Asc, None))

    given sort[T, EL <: Int, CL <: Int](using
        ValidateArgType[AsSqlExpr, T, "scalar"],
        CanInDistinctSortBy[Sort[T, Distinct[EL]], CL]
    ): AsDistinctSortItem[Sort[T, Distinct[EL]], CL] with
        def asSort(x: Sort[T, Distinct[EL]]): Sort[?, ?] =
            x

    given wrongExpr[T, CL <: Int](using
        a: AsExpr[T, CL],
        n: NotGiven[a.K <:< Distinct[?]],
        as: ValidateArgType[AsSqlExpr, a.R, "scalar"],
        i: CanInDistinctSortBy[T, CL]
    ): AsDistinctSortItem[T, CL] with
        def asSort(x: T): Sort[?, ?] =
            Sort(IrOrderingItem(a.asExpr(x).expr, SqlOrdering.Asc, None))

    given wrongSort[T, K <: ExprKind, CL <: Int](using
        NotGiven[K <:< Distinct[?]],
        ValidateArgType[AsSqlExpr, T, "scalar"],
        CanInDistinctSortBy[Sort[T, K], CL]
    ): AsDistinctSortItem[Sort[T, K], CL] with
        def asSort(x: Sort[T, K]): Sort[?, ?] =
            Sort(IrOrderingItem(x.ordering.expr, x.ordering.ordering, x.ordering.nullsOrdering))

/**
 * Collects distinct sort items for `sortBy` after `mapDistinct`.
 * `CL` is the current query context level.
 */
@implicitAmbiguous("This value cannot be converted to a sort expression.")
@implicitNotFound("This value cannot be converted to a sort expression.")
trait AsDistinctSort[T, CL <: Int]:
    /**
     * Converts the value to a list of `DistinctSort` values.
     */
    def asSorts(x: T): List[Sort[?, ?]]

object AsDistinctSort:
    given item[T, CL <: Int](using a: AsDistinctSortItem[T, CL]): AsDistinctSort[T, CL] with
        def asSorts(x: T): List[Sort[?, ?]] =
            a.asSort(x) :: Nil

    given tuple[H, T <: Tuple, CL <: Int](using
        h: AsDistinctSortItem[H, CL],
        t: AsDistinctSort[T, CL]
    ): AsDistinctSort[H *: T, CL] with
        def asSorts(x: H *: T): List[Sort[?, ?]] =
            h.asSort(x.head) :: t.asSorts(x.tail)

    given tuple1[H, CL <: Int](using
        h: AsDistinctSortItem[H, CL]
    ): AsDistinctSort[H *: EmptyTuple, CL] with
        def asSorts(x: H *: EmptyTuple): List[Sort[?, ?]] =
            h.asSort(x.head) :: Nil

/**
 * Lifts values, expressions, and subqueries for `sortBy` in a
 * window `over` clause. `CL` is the current query context level.
 */
@implicitAmbiguous("This value cannot be converted to a sort expression.")
@implicitNotFound("This value cannot be converted to a sort expression.")
trait AsOverSortItem[T, CL <: Int]:
    /**
     * The result type.
     */
    type R

    /**
     * The expression kind tuple of the sort item.
     */
    type KS <: Tuple

    /**
     * Converts the value to a `Sort`.
     */
    def asSort(x: T): Sort[?, ?]

object AsOverSortItem:
    type Aux[T, CL <: Int, O, OKS <: Tuple] = AsOverSortItem[T, CL]:
        type R = O

        type KS = OKS

    given expr[T, CL <: Int](using
        a: AsExpr[T, CL],
        as: ValidateArgType[AsSqlExpr, a.R, "scalar"],
        kt: KindToTuple[a.K],
        i: CanInWindow[kt.R]
    ): Aux[T, CL, a.R, kt.R] =
        new AsOverSortItem[T, CL]:
            type R = a.R

            type KS = kt.R

            def asSort(x: T): Sort[?, ?] =
                Sort(IrOrderingItem(a.asExpr(x).expr, SqlOrdering.Asc, None))

    given sort[T, EK <: ExprKind, CL <: Int](using
        as: ValidateArgType[AsSqlExpr, T, "scalar"],
        kt: KindToTuple[EK],
        i: CanInWindow[kt.R]
    ): Aux[Sort[T, EK], CL, T, kt.R] =
        new AsOverSortItem[Sort[T, EK], CL]:
            type R = T

            type KS = kt.R

            def asSort(x: Sort[T, EK]): Sort[?, ?] =
                x

/**
 * Collects sort items for `sortBy` in a window `over` clause.
 * `CL` is the current query context level.
 */
@implicitAmbiguous("This value cannot be converted to a sort expression.")
@implicitNotFound("This value cannot be converted to a sort expression.")
trait AsOverSort[T, CL <: Int]:
    /**
     * The result type.
     */
    type R

    /**
     * The combined kind tuple of the sort clause.
     */
    type KS <: Tuple

    /**
     * Converts the value to a list of `Sort` values.
     */
    def asSorts(x: T): List[Sort[?, ?]]

object AsOverSort:
    type Aux[T, CL <: Int, O, OKS <: Tuple] = AsOverSort[T, CL]:
        type R = O

        type KS = OKS

    given item[T, CL <: Int](using a: AsOverSortItem[T, CL]): Aux[T, CL, a.R, a.KS] =
        new AsOverSort[T, CL]:
            type R = a.R

            type KS = a.KS

            def asSorts(x: T): List[Sort[?, ?]] =
                a.asSort(x) :: Nil

    given tuple[H, T <: Tuple, CL <: Int](using
        h: AsOverSortItem[H, CL],
        t: AsOverSort[T, CL],
        c: CombineKindTuple[h.KS, t.KS]
    ): Aux[H *: T, CL, h.R *: WrapToTuple[t.R], c.R] =
        new AsOverSort[H *: T, CL]:
            type R = h.R *: WrapToTuple[t.R]

            type KS = c.R

            def asSorts(x: H *: T): List[Sort[?, ?]] =
                h.asSort(x.head) :: t.asSorts(x.tail)

    given tuple1[H, CL <: Int](using
        h: AsOverSortItem[H, CL],
        c: CombineKindTuple[h.KS, EmptyTuple]
    ): Aux[H *: EmptyTuple, CL, h.R *: EmptyTuple, c.R] =
        new AsOverSort[H *: EmptyTuple, CL]:
            type R = h.R *: EmptyTuple

            type KS = c.R

            def asSorts(x: H *: EmptyTuple): List[Sort[?, ?]] =
                h.asSort(x.head) :: Nil