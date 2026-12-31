package sqala.static.dsl.table

import sqala.metadata.SqlBoolean
import sqala.static.dsl.CompileTimeOnlyError

import scala.NamedTuple.NamedTuple
import scala.annotation.{compileTimeOnly, publicInBinary}

/**
 * A reusable graph schema descriptor created by `createGraph`.
 */
final class GraphSchema[Name <: String, N <: Tuple, V <: Tuple] @publicInBinary private[sqala] ()

/**
 * A vertex schema descriptor created by `vertex`.
 */
final class GraphVertexSchema[T, Label <: String] @publicInBinary private[sqala] ()

/**
 * An edge schema descriptor created by `edge`.
 */
final class GraphEdgeSchema[T, Label <: String] @publicInBinary private[sqala] ()

/**
 * Maps a graph schema element type to its pattern term type.
 */
type GraphElement[S] =
    S match
        case GraphVertexSchema[t, l] =>
            GraphVertex[t, l]
        case GraphEdgeSchema[t, l] =>
            GraphEdge[t, l]

/**
 * Maps a tuple of graph schema element types to pattern term types.
 */
type GraphElements[V <: Tuple] <: Tuple =
    V match
        case EmptyTuple =>
            EmptyTuple
        case h *: t =>
            GraphElement[h] *: GraphElements[t]

/**
 * Creates a vertex schema for a graph query.
 *
 * {{{
 * val friendGraph = createGraph("friend_graph")(
 *     person = vertex[Person]("person"),
 *     friends = edge[Friendship]("friendship")
 * )
 * }}}
 */
inline def vertex[T](label: String): GraphVertexSchema[T, label.type] =
    new GraphVertexSchema[T, label.type]()

/**
 * Creates an edge schema for a graph query.
 *
 * {{{
 * val friendGraph = createGraph("friend_graph")(
 *     person = vertex[Person]("person"),
 *     friends = edge[Friendship]("friendship")
 * )
 * }}}
 */
inline def edge[T](label: String): GraphEdgeSchema[T, label.type] =
    new GraphEdgeSchema[T, label.type]()

/**
 * Combines vertex and edge schemas into a reusable graph descriptor.
 *
 * {{{
 * val friendGraph = createGraph("friend_graph")(
 *     person = vertex[Person]("person"),
 *     friends = edge[Friendship]("friendship")
 * )
 * }}}
 */
inline def createGraph[N <: Tuple, V <: Tuple](
    name: String
)(
    labels: NamedTuple[N, V]
): GraphSchema[name.type, N, V] =
    val _ = (name, labels)
    new GraphSchema[name.type, N, V]()

/**
 * A graph schema in scope inside a `graphTable` callback.
 */
final class Graph[N <: Tuple, V <: Tuple] private[sqala] () extends Selectable:
    /**
     * The structural type declaring schema field names and their graph terms.
     */
    type Fields = NamedTuple[N, V]

    /**
     * Compile-time accessor for a graph schema field.
     *
     * {{{
     * g.person
     * }}}
     */
    def selectDynamic(name: String): Any =
        throw new CompileTimeOnlyError("selectDynamic")

    /**
     * Starts a graph pattern match inside `graphTable`.
     *
     * {{{
     * graphTable(friendGraph)(g =>
     *     g.matching(("a" is g.person) |->| ("b" is g.person))
     *         .columns(p => (a = p.a.name, b = p.b.name))
     * )
     * }}}
     */
    @compileTimeOnly("Method `matching` can only be used at compile time.")
    def matching[PN <: Tuple, PV <: Tuple](
        pattern: GraphPattern[PN, PV]
    ): GraphMatch[PN, PV] =
        throw new CompileTimeOnlyError("matching")

/**
 * A term in a graph pattern.
 */
sealed trait GraphPatternTerm

/**
 * A vertex pattern term inside a graph pattern.
 */
final class GraphVertex[T, Label <: String] private[sqala] ()
    extends GraphPatternTerm

/**
 * An edge pattern term inside a graph pattern.
 */
final class GraphEdge[T, Label <: String] private[sqala] ()
    extends GraphPatternTerm:

    /**
     * Adds a `WHERE` predicate to this edge pattern.
     *
     * {{{
     * g.matching(("a" is g.person) |->| ("f" is g.friends.filter(f => f.since > 0)) |->| ("b" is g.person))
     * }}}
     */
    @compileTimeOnly("Method `filter` can only be used at compile time.")
    def filter[F](f: T => F)(using SqlBoolean[F]): GraphEdge[T, Label] =
        throw new CompileTimeOnlyError("filter")

    /**
     * Zero or more edge repetitions. Maps to `*`.
     *
     * {{{
     * g.matching(("a" is g.person) |->| ("f" is g.friends.*) |->| ("b" is g.person))
     * }}}
     */
    @compileTimeOnly("Method `*` can only be used at compile time.")
    def * : GraphEdge[T, Label] =
        throw new CompileTimeOnlyError("*")

    /**
     * One or more edge repetitions. Maps to `+`.
     *
     * {{{
     * g.matching(("a" is g.person) |->| ("f" is g.friends.+) |->| ("b" is g.person))
     * }}}
     */
    @compileTimeOnly("Method `+` can only be used at compile time.")
    def + : GraphEdge[T, Label] =
        throw new CompileTimeOnlyError("+")

    /**
     * Zero or one edge repetition. Maps to `?`.
     *
     * {{{
     * g.matching(("a" is g.person) |->| ("f" is g.friends.?) |->| ("b" is g.person))
     * }}}
     */
    @compileTimeOnly("Method `?` can only be used at compile time.")
    def ? : GraphEdge[T, Label] =
        throw new CompileTimeOnlyError("?")

    /**
     * Between `start` and `end` edge repetitions. Maps to `{start, end}`.
     *
     * {{{
     * g.matching(("a" is g.person) |->| ("f" is g.friends.between(1, 3)) |->| ("b" is g.person))
     * }}}
     */
    @compileTimeOnly("Method `between` can only be used at compile time.")
    def between(start: Int, end: Int): GraphEdge[T, Label] =
        throw new CompileTimeOnlyError("between")

    /**
     * At least `x` edge repetitions. Maps to `{x,}`.
     *
     * {{{
     * g.matching(("a" is g.person) |->| ("f" is g.friends.least(2)) |->| ("b" is g.person))
     * }}}
     */
    @compileTimeOnly("Method `least` can only be used at compile time.")
    def least(x: Int): GraphEdge[T, Label] =
        throw new CompileTimeOnlyError("least")

    /**
     * At most `x` edge repetitions. Maps to `{,x}`.
     *
     * {{{
     * g.matching(("a" is g.person) |->| ("f" is g.friends.most(3)) |->| ("b" is g.person))
     * }}}
     */
    @compileTimeOnly("Method `most` can only be used at compile time.")
    def most(x: Int): GraphEdge[T, Label] =
        throw new CompileTimeOnlyError("most")

    /**
     * Exactly `x` edge repetitions. Maps to `{x}`.
     *
     * {{{
     * g.matching(("a" is g.person) |->| ("f" is g.friends.at(2)) |->| ("b" is g.person))
     * }}}
     */
    @compileTimeOnly("Method `at` can only be used at compile time.")
    def at(x: Int): GraphEdge[T, Label] =
        throw new CompileTimeOnlyError("at")

/**
 * A graph pattern after a vertex and an edge, waiting for the next vertex.
 */
final class GraphPatternPart[N <: Tuple, V <: Tuple] private[sqala] ():
    /**
     * Connects to a vertex with an undirected dash symbol.
     *
     * {{{
     * g.matching(("a" is g.person) |-| ("f" is g.friends) |-| ("b" is g.person))
     * }}}
     */
    @compileTimeOnly("Method `|-|` can only be used at compile time.")
    def |-|[PN <: String, ET, EL <: String](
        pattern: GraphPattern[Tuple1[PN], Tuple1[GraphVertex[ET, EL]]]
    ): GraphPattern[Tuple.Append[N, PN], Tuple.Concat[V, Tuple1[GraphVertex[ET, EL]]]] =
        throw new CompileTimeOnlyError("|-|")

    /**
     * Connects to a vertex with an undirected tilde symbol.
     *
     * {{{
     * g.matching(("a" is g.person) |~| ("f" is g.friends) |~| ("b" is g.person))
     * }}}
     */
    @compileTimeOnly("Method `|~|` can only be used at compile time.")
    def |~|[PN <: String, ET, EL <: String](
        pattern: GraphPattern[Tuple1[PN], Tuple1[GraphVertex[ET, EL]]]
    ): GraphPattern[Tuple.Append[N, PN], Tuple.Concat[V, Tuple1[GraphVertex[ET, EL]]]] =
        throw new CompileTimeOnlyError("|~|")

    /**
     * Connects to a vertex with a right-arrow symbol.
     *
     * {{{
     * g.matching(("a" is g.person) |->| ("f" is g.friends) |->| ("b" is g.person))
     * }}}
     */
    @compileTimeOnly("Method `|->|` can only be used at compile time.")
    def |->|[PN <: String, ET, EL <: String](
        pattern: GraphPattern[Tuple1[PN], Tuple1[GraphVertex[ET, EL]]]
    ): GraphPattern[Tuple.Append[N, PN], Tuple.Concat[V, Tuple1[GraphVertex[ET, EL]]]] =
        throw new CompileTimeOnlyError("|->|")

    /**
     * Connects to a vertex with a right-tilde-arrow symbol.
     *
     * {{{
     * g.matching(("a" is g.person) |~>| ("f" is g.friends) |~>| ("b" is g.person))
     * }}}
     */
    @compileTimeOnly("Method `|~>|` can only be used at compile time.")
    def |~>|[PN <: String, ET, EL <: String](
        pattern: GraphPattern[Tuple1[PN], Tuple1[GraphVertex[ET, EL]]]
    ): GraphPattern[Tuple.Append[N, PN], Tuple.Concat[V, Tuple1[GraphVertex[ET, EL]]]] =
        throw new CompileTimeOnlyError("|~>|")

/**
 * A graph pattern at a vertex, ready to connect to an edge.
 */
final class GraphPattern[N <: Tuple, V <: Tuple] private[sqala] ():
    /**
     * Connects to an edge with an undirected dash symbol.
     *
     * {{{
     * g.matching(("a" is g.person) |-| ("f" is g.friends) |-| ("b" is g.person))
     * }}}
     */
    @compileTimeOnly("Method `|-|` can only be used at compile time.")
    def |-|[PN <: String, ET, EL <: String](
        pattern: GraphPattern[Tuple1[PN], Tuple1[GraphEdge[ET, EL]]]
    ): GraphPatternPart[Tuple.Append[N, PN], Tuple.Concat[V, Tuple1[GraphEdge[ET, EL]]]] =
        throw new CompileTimeOnlyError("|-|")

    /**
     * Connects to an edge with an undirected tilde symbol.
     *
     * {{{
     * g.matching(("a" is g.person) |~| ("f" is g.friends) |~| ("b" is g.person))
     * }}}
     */
    @compileTimeOnly("Method `|~|` can only be used at compile time.")
    def |~|[PN <: String, ET, EL <: String](
        pattern: GraphPattern[Tuple1[PN], Tuple1[GraphEdge[ET, EL]]]
    ): GraphPatternPart[Tuple.Append[N, PN], Tuple.Concat[V, Tuple1[GraphEdge[ET, EL]]]] =
        throw new CompileTimeOnlyError("|~|")

    /**
     * Connects to an edge with a left-arrow symbol.
     *
     * {{{
     * g.matching(("a" is g.person) |<-| ("f" is g.friends) |<-| ("b" is g.person))
     * }}}
     */
    @compileTimeOnly("Method `|<-|` can only be used at compile time.")
    def |<-|[PN <: String, ET, EL <: String](
        pattern: GraphPattern[Tuple1[PN], Tuple1[GraphEdge[ET, EL]]]
    ): GraphPatternPart[Tuple.Append[N, PN], Tuple.Concat[V, Tuple1[GraphEdge[ET, EL]]]] =
        throw new CompileTimeOnlyError("|<-|")

    /**
     * Connects to an edge with a left-tilde-arrow symbol.
     *
     * {{{
     * g.matching(("a" is g.person) |<~| ("f" is g.friends) |<~| ("b" is g.person))
     * }}}
     */
    @compileTimeOnly("Method `|<~|` can only be used at compile time.")
    def |<~|[PN <: String, ET, EL <: String](
        pattern: GraphPattern[Tuple1[PN], Tuple1[GraphEdge[ET, EL]]]
    ): GraphPatternPart[Tuple.Append[N, PN], Tuple.Concat[V, Tuple1[GraphEdge[ET, EL]]]] =
        throw new CompileTimeOnlyError("|<~|")

/**
 * Associates a literal pattern alias with a vertex or edge schema term.
 *
 * {{{
 * "a" is g.person
 * }}}
 */
extension (s: String)
    /**
     * Binds a pattern alias to a vertex or edge term.
     *
     * {{{
     * "a" is g.person
     * }}}
     */
    @compileTimeOnly("Method `is` can only be used at compile time.")
    infix def is[T <: GraphPatternTerm](
        term: T
    ): GraphPattern[Tuple1[s.type], Tuple1[T]] =
        throw new CompileTimeOnlyError("is")

/**
 * Maps a pattern term type to the entity row type exposed to callbacks.
 */
type GraphPatternRow[T] =
    T match
        case GraphVertex[t, l] =>
            t
        case GraphEdge[t, l] =>
            t

/**
 * Maps a tuple of pattern term types to entity row types.
 */
type GraphPatternRows[V <: Tuple] <: Tuple =
    V match
        case EmptyTuple =>
            EmptyTuple
        case h *: t =>
            GraphPatternRow[h] *: GraphPatternRows[t]

/**
 * The row shape exposed to `filter` and `columns` callbacks on a graph match.
 */
type GraphPatternView[N <: Tuple, V <: Tuple] =
    NamedTuple[N, GraphPatternRows[V]]

/**
 * A graph match after `matching`, supporting match filters and output columns.
 */
final class GraphMatch[N <: Tuple, V <: Tuple] private[sqala] ():
    /**
     * Adds a `WHERE` condition to the graph match.
     *
     * {{{
     * g.matching(("a" is g.person) |->| ("b" is g.person))
     *     .filter(p => p.a.id > 1)
     * }}}
     */
    @compileTimeOnly("Method `filter` can only be used at compile time.")
    def filter[F](
        f: GraphPatternView[N, V] => F
    ): GraphMatch[N, V] =
        throw new CompileTimeOnlyError("filter")

    /**
     * Defines the output columns of the graph table.
     *
     * {{{
     * graphTable(friendGraph)(g =>
     *     g.matching(("a" is g.person) |->| ("b" is g.person))
     *         .columns(p => (a = p.a.name, b = p.b.name))
     * )
     * }}}
     */
    @compileTimeOnly("Method `columns` can only be used at compile time.")
    def columns[MN <: Tuple, MV <: Tuple](
        f: GraphPatternView[N, V] => NamedTuple[MN, MV]
    ): GraphTable[NamedTuple[MN, MV]] =
        throw new CompileTimeOnlyError("columns")

/**
 * A graph table source produced by `graphTable`, ready to pass to `from`.
 */
final class GraphTable[R] private[sqala] ()

/**
 * Defines a graph table from a graph schema.
 *
 * {{{
 * from(
 *     graphTable(friendGraph)(g =>
 *         g.matching(
 *             ("a" is g.person) |-|
 *             ("f" is g.friends.filter(f => f.personAId > 1)) |->|
 *             ("b" is g.person)
 *         ).filter(p => p.a.id > 1)
 *          .columns(p => (personA = p.a.name, personB = p.b.name, since = p.f.since))
 *     )
 * )
 * }}}
 */
@compileTimeOnly("Method `graphTable` can only be used at compile time.")
def graphTable[Name <: String, N <: Tuple, V <: Tuple, R](
    schema: GraphSchema[Name, N, V]
)(
    f: Graph[N, GraphElements[V]] => GraphTable[R]
): GraphTable[R] =
    throw new CompileTimeOnlyError("graphTable")