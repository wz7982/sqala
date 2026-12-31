package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.test.StaticFixture.expect

/**
 * How types flow through query composition: a subquery used as a value
 * becomes optional, a named projection used as a table source keeps its
 * column types, an outer join makes the nullable side optional, and a set
 * operation widens column by column.
 */
class T4_QueryResult extends munit.FunSuite:
    test("a scalar subquery used as a value becomes optional"):
        QueryCompiler.compile(from[User].map(u => (from[Post].filter(p => p.userId === u.id).map(p => max(p.viewCount)).asExpr: Option[Int])))
        QueryCompiler.compile(from[User].map(u => (from[Post].filter(p => p.userId === u.id).map(p => p.viewCount).take(1).asExpr: Option[Int])))
        QueryCompiler.compile(from[Wide].map(_ => (from[Wide].map(x => x.score).take(1).asExpr: Option[Long])))
        QueryCompiler.compile(from[User].map(u => (from[Post].filter(p => p.userId === u.id).map(p => p.title).take(1).asExpr: Option[String])))

    test("a named projection used as a table source keeps its column types"):
        QueryCompiler.compile(from(from[User].map(u => (id = u.id, name = u.name))).map(t => (t.id: Int)))
        QueryCompiler.compile(from(from[User].map(u => (id = u.id, name = u.name))).map(t => (t.name: String)))
        QueryCompiler.compile(from(from[Wide].map(w => (score = w.score))).map(t => (t.score: Option[Long])))
        QueryCompiler.compile(from(from[Nums].map(n => (v = n.i + n.l))).map(t => (t.v: Long)))
        QueryCompiler.compile(from(from[Nums].map(n => (v = n.oi.getOrElse(0)))).map(t => (t.v: Int)))

    test("a single field projection keeps its field name as a table source"):
        QueryCompiler.compile(from(from[User].map(u => (name = u.name))).map(t => (t.name: String)))

    test("a set operation widens column by column"):
        QueryCompiler.compile(from(from[Nums].map(n => (v = n.i)).union(from[Nums].map(n => (v = n.l)))).map(t => (t.v: Long)))
        QueryCompiler.compile(from(from[Nums].map(n => (v = n.i)).union(from[Nums].map(n => (v = n.bd)))).map(t => (t.v: BigDecimal)))
        QueryCompiler.compile(from(from[Nums].map(n => (v = n.i)).union(from[Nums].map(n => (v = n.oi)))).map(t => (t.v: Option[Int])))
        QueryCompiler.compile(from(from[Nums].map(n => (a = n.i, b = n.f)).union(from[Nums].map(n => (a = n.l, b = n.d))))
            .map(t => ((t.a: Long), (t.b: Double)))
        )

    test("an outer join makes the nullable side optional"):
        QueryCompiler.compile(from[User].leftJoin[Post].on((u, p) => u.id === p.?.userId).map((_, p) => (p.?.title: Option[String])))
        QueryCompiler.compile(from[User].leftJoin[Post].on((u, p) => u.id === p.?.userId).map((u, _) => (u.id: Int)))
        QueryCompiler.compile(from[User].rightJoin[Post].on((u, p) => u.?.id === p.userId).map((u, _) => (u.?.id: Option[Int])))
        QueryCompiler.compile(from[User].fullJoin[Post].on((u, p) => u.?.id === p.?.userId).map((u, p) => ((u.?.id: Option[Int]), (p.?.title: Option[String]))))
        QueryCompiler.compile(from[User].join[Post].on((u, p) => u.id === p.userId).map((_, p) => (p.title: String)))

    test("an outer join keeps an already optional column single-wrapped"):
        QueryCompiler.compile(from[Wide].leftJoin[Wide].on((a, b) => a.id === b.?.id).map((_, b) => (b.?.score: Option[Long])))

    test("a grouping key keeps its type and aggregates stay optional"):
        QueryCompiler.compile(from[Post].groupBy(p => p.userId).map(p => ((p.userId): Int)))
        QueryCompiler.compile(from[Post].groupBy(p => p.userId).map(p => (count(): Long)))
        QueryCompiler.compile(from[Post].groupBy(p => p.userId).map(p => (sum(p.viewCount): Option[BigDecimal])))
        QueryCompiler.compile(from[Post].groupBy(p => p.userId).map(p => (max(p.viewCount): Option[Int])))
        QueryCompiler.compile(from[Post].groupBy(p => (cid = p.userId)).map(p => ((p.userId): Int)))

    test("the recursive level counter is an int"):
        QueryCompiler.compile(from[Node].connectBy((n, prior) => n.parentId === prior.id).startWith(n => n.parentId.isEmpty)
            .map((_, l) => (l: Int))
        )
        QueryCompiler.compile(from[Node].connectBy((n, prior) => n.parentId === prior.id).startWith(n => n.parentId.isEmpty)
            .map((_, l) => (l + 1: Int))
        )

    test("a quantified or existence test yields a boolean"):
        QueryCompiler.compile(from[User].map(u => (exists(from[Post].filter(p => p.userId === u.id).map(p => p.id)): Boolean)))
        QueryCompiler.compile(from[User].map(u => (u.id.in(from[Post].map(p => p.userId)): Boolean)))
        QueryCompiler.compile(from[User].map(u => (u.id === any(from[Post].map(p => p.userId)): Boolean)))
        QueryCompiler.compile(from[User].map(u => (u.id > all(from[Post].map(p => p.userId)): Boolean)))
        QueryCompiler.compile(from[User].map(u => (u.id.in(List(1, 2, 3)): Boolean)))

    test("an optional operand makes a quantified test optional"):
        QueryCompiler.compile(from[Wide].map(w => (w.score.in(from[Nums].map(n => n.oi)): Option[Boolean])))
        QueryCompiler.compile(from[Wide].map(w => (w.score === any(from[Nums].map(n => n.oi)): Option[Boolean])))
        QueryCompiler.compile(from[Wide].map(w => (w.score.in(List(1L, 2L)): Option[Boolean])))

    test("a lateral join keeps the projected column types"):
        QueryCompiler.compile(from[User].joinLateral(u => from[Post].filter(p => p.userId === u.id).map(p => (t = p.title))).on((_, _) => true)
            .map((_, p) => (p.t: String))
        )
        QueryCompiler.compile(from[User].leftJoinLateral(u => from[Post].filter(p => p.userId === u.id).map(p => (t = p.title))).on((_, _) => true)
            .map((_, p) => (p.t: Option[String]))
        )

    test("projection modifiers keep the result type"):
        QueryCompiler.compile(from[User].mapDistinct(u => (u.name: String)))
        QueryCompiler.compile(from[User].map(u => (u.id: Int)).sortBy(x => x).take(10).drop(5))
        QueryCompiler.compile(from[Nums].map(n => (sum(n.i).filter(n.i > 0): Option[BigDecimal])))