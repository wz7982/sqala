package sqala.test

import sqala.ast.expr.*
import sqala.ast.order.*
import sqala.ast.table.*
import sqala.test.Coverage.assertCoverage

class L1_Printer_Graph extends munit.FunSuite:
    import QueryFixture.*

    def lines(xs: String*): String = xs.mkString("\n")

    def vertex(n: String): SqlGraphPatternTerm = SqlGraphPatternTerm.Vertex(Some(n), None, None)

    val symbols: Map[String, (SqlGraphSymbol, String)] = Map(
        "Dash" -> (SqlGraphSymbol.Dash, "-"),
        "Tilde" -> (SqlGraphSymbol.Tilde, "~"),
        "LeftArrow" -> (SqlGraphSymbol.LeftArrow, "<-"),
        "RightArrow" -> (SqlGraphSymbol.RightArrow, "->"),
        "LeftTildeArrow" -> (SqlGraphSymbol.LeftTildeArrow, "<~"),
        "RightTildeArrow" -> (SqlGraphSymbol.RightTildeArrow, "~>"),
        "LeftRightArrow" -> (SqlGraphSymbol.LeftRightArrow, "<->")
    )

    def graph(term: SqlGraphPatternTerm): SqlTable.Graph =
        SqlTable.Graph(
            false, "g", None, nel(SqlGraphPattern(None, None, term)), None, None, None, List(item(col("x"))), None, None, None
        )

    test("graph coverage"):
        assertCoverage[SqlGraphSymbol]("Dash", "Tilde", "LeftArrow", "RightArrow", "LeftTildeArrow", "RightTildeArrow", "LeftRightArrow")
        assertCoverage[SqlGraphQuantifier]("Asterisk", "Question", "Plus", "Between", "Quantity")
        assertCoverage[SqlGraphLabel]("Label", "Percent", "Negation", "Conjunction", "Union")
        assertCoverage[SqlGraphPatternTerm]("Quantified", "Vertex", "Edge", "Concatenation", "Union", "Alternation", "Parenthesized", "Simplified")
        assertCoverage[SqlGraphMatchMode]("Repeatable", "Different")
        assertCoverage[SqlGraphRepeatableMode]("Element", "ElementBindings", "Elements")
        assertCoverage[SqlGraphDifferentMode]("Edge", "EdgeBindings", "Edges")
        assertCoverage[SqlGraphRowsMode]("Match", "Vertex", "Step")
        assertCoverage[SqlGraphExportMode]("AllSingletons", "Singletons", "NoSingletons")
        assertCoverage[SqlGraphPathMode]("Walk", "Trail", "Simple", "Acyclic")
        assertCoverage[SqlGraphPathPrefix]("Mode", "All", "Any", "AllShortest", "AnyShortest", "Shortest", "ShortestGroups")
        assertCoverage[SqlGraphSimplifiedDirection]("Left", "Undirected", "Right", "LeftOrUndirected", "UndirectedOrRight", "LeftOrRight", "AnyDirection")
        assertCoverage[SqlGraphSimplifiedTerm]("Label", "Parenthesized", "Negation", "Override", "Conjunction", "Concatenation", "Quantified", "Questioned", "Union", "Alternation")
        assertCoverage[SqlGraphElementPredicatePart]("Directed", "Labeled", "SourceOf", "DestinationOf", "Bound", "AllDifferent", "Same", "PropertyExists")
        assertEquals(symbols.keySet, Coverage.casesOf[SqlGraphSymbol])

    test("edge symbol tokens"):
        for (name, (s, expected)) <- symbols.toList.sortBy(_._1) do
            assertEquals(createSql(_.printGraphSymbol(s)), expected, name)

    test("graph quantifier tokens"):
        assertEquals(createSql(_.printGraphQuantifier(SqlGraphQuantifier.Asterisk)), "*")
        assertEquals(createSql(_.printGraphQuantifier(SqlGraphQuantifier.Question)), "?")
        assertEquals(createSql(_.printGraphQuantifier(SqlGraphQuantifier.Plus)), "+")
        assertEquals(createSql(_.printGraphQuantifier(SqlGraphQuantifier.Quantity(num(2)))), "{2}")
        assertEquals(
            createSql(_.printGraphQuantifier(SqlGraphQuantifier.Between(Some(num(1)), Some(num(3))))),
            "{1,3}"
        )
        assertEquals(createSql(_.printGraphQuantifier(SqlGraphQuantifier.Between(Some(num(1)), None))), "{1,}")
        assertEquals(createSql(_.printGraphQuantifier(SqlGraphQuantifier.Between(None, Some(num(3))))), "{,3}")

    test("graph label tokens"):
        assertEquals(createSql(_.printGraphLabel(SqlGraphLabel.Label("L"))), """"L"""")
        assertEquals(createSql(_.printGraphLabel(SqlGraphLabel.Percent)), "%")
        assertEquals(createSql(_.printGraphLabel(SqlGraphLabel.Negation(SqlGraphLabel.Label("L")))), """!("L")""")
        assertEquals(
            createSql(_.printGraphLabel(SqlGraphLabel.Conjunction(SqlGraphLabel.Label("A"), SqlGraphLabel.Label("B")))),
            """"A" & "B""""
        )
        assertEquals(
            createSql(_.printGraphLabel(SqlGraphLabel.Union(SqlGraphLabel.Label("A"), SqlGraphLabel.Label("B")))),
            """"A" | "B""""
        )

    test("label alternation inside a conjunction is parenthesized"):
        val or = SqlGraphLabel.Union(SqlGraphLabel.Label("A"), SqlGraphLabel.Label("B"))
        assertEquals(
            createSql(_.printGraphLabel(SqlGraphLabel.Conjunction(or, SqlGraphLabel.Label("C")))),
            """("A" | "B") & "C""""
        )
        assertEquals(
            createSql(_.printGraphLabel(SqlGraphLabel.Conjunction(SqlGraphLabel.Label("C"), or))),
            """"C" & ("A" | "B")"""
        )

    test("vertex pattern combinations"):
        assertEquals(createSql(_.printGraphPatternTerm(SqlGraphPatternTerm.Vertex(None, None, None))), "()")
        assertEquals(createSql(_.printGraphPatternTerm(vertex("a"))), """("a")""")
        assertEquals(
            createSql(_.printGraphPatternTerm(
                SqlGraphPatternTerm.Vertex(None, Some(SqlGraphLabel.Label("L")), None)
            )),
            """(IS "L")"""
        )
        assertEquals(
            createSql(_.printGraphPatternTerm(
                SqlGraphPatternTerm.Vertex(Some("a"), Some(SqlGraphLabel.Percent), Some(gt(col("x"), 0)))
            )),
            """("a" IS % WHERE "x" > 0)"""
        )

    test("edge pattern combinations"):
        val base: SqlGraphPatternTerm.Edge =
            SqlGraphPatternTerm.Edge(SqlGraphSymbol.Dash, None, None, None, SqlGraphSymbol.RightArrow)
        assertEquals(createSql(_.printGraphPatternTerm(base)), "-[]->")
        assertEquals(
            createSql(_.printGraphPatternTerm(base.copy(
                leftSymbol = SqlGraphSymbol.LeftTildeArrow,
                name = Some("e"),
                label = Some(SqlGraphLabel.Label("L")),
                where = Some(gt(col("x"), 0)),
                rightSymbol = SqlGraphSymbol.RightTildeArrow
            ))),
            """<~["e" IS "L" WHERE "x" > 0]~>"""
        )

    test("quantified pattern term"):
        assertEquals(
            createSql(_.printGraphPatternTerm(
                SqlGraphPatternTerm.Quantified(vertex("a"), SqlGraphQuantifier.Plus)
            )),
            """("a")+"""
        )
        val and = SqlGraphPatternTerm.Concatenation(vertex("a"), vertex("b"))
        assertEquals(
            createSql(_.printGraphPatternTerm(SqlGraphPatternTerm.Quantified(and, SqlGraphQuantifier.Asterisk))),
            """(("a") ("b"))*"""
        )

    test("pattern term operators and precedence"):
        val a = vertex("a")
        val b = vertex("b")
        val c = vertex("c")
        assertEquals(createSql(_.printGraphPatternTerm(SqlGraphPatternTerm.Concatenation(a, b))), """("a") ("b")""")
        assertEquals(createSql(_.printGraphPatternTerm(SqlGraphPatternTerm.Union(a, b))), """("a") | ("b")""")
        assertEquals(createSql(_.printGraphPatternTerm(SqlGraphPatternTerm.Alternation(a, b))), """("a") |+| ("b")""")

        val or = SqlGraphPatternTerm.Union(a, b)
        assertEquals(
            createSql(_.printGraphPatternTerm(SqlGraphPatternTerm.Concatenation(or, c))),
            """(("a") | ("b")) ("c")"""
        )
        val alternation = SqlGraphPatternTerm.Alternation(a, b)
        assertEquals(
            createSql(_.printGraphPatternTerm(SqlGraphPatternTerm.Union(alternation, c))),
            """(("a") |+| ("b")) | ("c")"""
        )
        assertEquals(
            createSql(_.printGraphPatternTerm(SqlGraphPatternTerm.Alternation(or, c))),
            """(("a") | ("b")) |+| ("c")"""
        )

    test("pattern term same-operator chains stay flat"):
        val a = vertex("a")
        val b = vertex("b")
        val c = vertex("c")
        assertEquals(
            createSql(_.printGraphPatternTerm(SqlGraphPatternTerm.Union(SqlGraphPatternTerm.Union(a, b), c))),
            """("a") | ("b") | ("c")"""
        )
        assertEquals(
            createSql(_.printGraphPatternTerm(SqlGraphPatternTerm.Alternation(SqlGraphPatternTerm.Alternation(a, b), c))),
            """("a") |+| ("b") |+| ("c")"""
        )

    test("named graph pattern"):
        assertEquals(
            createSql(_.printGraphPattern(SqlGraphPattern(Some("p"), None, vertex("a")))),
            """"p" = ("a")"""
        )

    test("graph match mode"):
        assertEquals(
            createSql(_.printGraphMatchMode(SqlGraphMatchMode.Repeatable(SqlGraphRepeatableMode.Element))),
            "REPEATABLE ELEMENT"
        )
        assertEquals(
            createSql(_.printGraphMatchMode(SqlGraphMatchMode.Repeatable(SqlGraphRepeatableMode.ElementBindings))),
            "REPEATABLE ELEMENT BINDINGS"
        )
        assertEquals(
            createSql(_.printGraphMatchMode(SqlGraphMatchMode.Repeatable(SqlGraphRepeatableMode.Elements))),
            "REPEATABLE ELEMENTS"
        )
        assertEquals(
            createSql(_.printGraphMatchMode(SqlGraphMatchMode.Different(SqlGraphDifferentMode.Edge))),
            "DIFFERENT EDGE"
        )
        assertEquals(
            createSql(_.printGraphMatchMode(SqlGraphMatchMode.Different(SqlGraphDifferentMode.EdgeBindings))),
            "DIFFERENT EDGE BINDINGS"
        )
        assertEquals(
            createSql(_.printGraphMatchMode(SqlGraphMatchMode.Different(SqlGraphDifferentMode.Edges))),
            "DIFFERENT EDGES"
        )

    test("graph rows mode"):
        assertEquals(createSql(_.printGraphRowsMode(SqlGraphRowsMode.Match)), "ONE ROW PER MATCH")
        assertEquals(
            createSql(_.printGraphRowsMode(SqlGraphRowsMode.Vertex("a", Nil))),
            """ONE ROW PER VERTEX ("a")"""
        )
        assertEquals(
            createSql(_.printGraphRowsMode(SqlGraphRowsMode.Vertex("a", List("p", "q")))),
            """ONE ROW PER VERTEX ("a") IN ("p", "q")"""
        )
        assertEquals(
            createSql(_.printGraphRowsMode(SqlGraphRowsMode.Step("a", "e", "b", Nil))),
            """ONE ROW PER STEP ("a", "e", "b")"""
        )
        assertEquals(
            createSql(_.printGraphRowsMode(SqlGraphRowsMode.Step("a", "e", "b", List("p")))),
            """ONE ROW PER STEP ("a", "e", "b") IN ("p")"""
        )

    test("graph export mode"):
        assertEquals(
            createSql(_.printGraphExportMode(SqlGraphExportMode.AllSingletons(List("p", "q")))),
            """EXPORT ALL SINGLETONS EXCEPT ("p", "q")"""
        )
        assertEquals(
            createSql(_.printGraphExportMode(SqlGraphExportMode.AllSingletons(Nil))),
            "EXPORT ALL SINGLETONS"
        )
        assertEquals(
            createSql(_.printGraphExportMode(SqlGraphExportMode.Singletons(nel("p")))),
            """EXPORT SINGLETONS ("p")"""
        )
        assertEquals(createSql(_.printGraphExportMode(SqlGraphExportMode.NoSingletons)), "EXPORT NO SINGLETONS")

    test("graph table"):
        assertEquals(
            createSql(_.printTable(graph(vertex("a")))),
            lines(
                "GRAPH_TABLE(",
                """    "g"""",
                "    MATCH",
                """        ("a")""",
                "    COLUMNS(",
                """        "x"""",
                "    )",
                ")"
            )
        )

    test("graph table with all clauses"):
        val g = graph(vertex("a")).copy(
            withLateral = true,
            matchMode = Some(SqlGraphMatchMode.Different(SqlGraphDifferentMode.Edges)),
            where = Some(gt(col("x"), 0)),
            rowsMode = Some(SqlGraphRowsMode.Match),
            exportMode = Some(SqlGraphExportMode.NoSingletons),
            alias = Some(SqlTableAlias("t", Nil))
        )
        assertEquals(
            createSql(_.printTable(g)),
            lines(
                "LATERAL GRAPH_TABLE(",
                """    "g"""",
                "    MATCH DIFFERENT EDGES",
                """        ("a")""",
                "    WHERE",
                """        "x" > 0""",
                "    ONE ROW PER MATCH",
                "    COLUMNS(",
                """        "x"""",
                "    )",
                "    EXPORT NO SINGLETONS",
                """) AS "t""""
            )
        )

    test("graph path mode prefix"):
        assertEquals(createSql(_.printGraphPathPrefix(SqlGraphPathPrefix.Mode(SqlGraphPathMode.Walk, false))), "WALK")
        assertEquals(createSql(_.printGraphPathPrefix(SqlGraphPathPrefix.Mode(SqlGraphPathMode.Trail, true))), "TRAIL PATHS")
        assertEquals(createSql(_.printGraphPathPrefix(SqlGraphPathPrefix.Mode(SqlGraphPathMode.Simple, true))), "SIMPLE PATHS")
        assertEquals(createSql(_.printGraphPathPrefix(SqlGraphPathPrefix.Mode(SqlGraphPathMode.Acyclic, false))), "ACYCLIC")

    test("graph path search prefix"):
        assertEquals(createSql(_.printGraphPathPrefix(SqlGraphPathPrefix.All(None, false))), "ALL")
        assertEquals(createSql(_.printGraphPathPrefix(SqlGraphPathPrefix.All(Some(SqlGraphPathMode.Walk), true))), "ALL WALK PATHS")
        assertEquals(createSql(_.printGraphPathPrefix(SqlGraphPathPrefix.Any(None, None, false))), "ANY")
        assertEquals(createSql(_.printGraphPathPrefix(SqlGraphPathPrefix.Any(Some(num(3)), Some(SqlGraphPathMode.Trail), true))), "ANY 3 TRAIL PATHS")
        assertEquals(createSql(_.printGraphPathPrefix(SqlGraphPathPrefix.AllShortest(None, false))), "ALL SHORTEST")
        assertEquals(createSql(_.printGraphPathPrefix(SqlGraphPathPrefix.AllShortest(Some(SqlGraphPathMode.Simple), true))), "ALL SHORTEST SIMPLE PATHS")
        assertEquals(createSql(_.printGraphPathPrefix(SqlGraphPathPrefix.AnyShortest(None, false))), "ANY SHORTEST")
        assertEquals(createSql(_.printGraphPathPrefix(SqlGraphPathPrefix.Shortest(num(2), None, false))), "SHORTEST 2")
        assertEquals(createSql(_.printGraphPathPrefix(SqlGraphPathPrefix.Shortest(num(2), Some(SqlGraphPathMode.Acyclic), true))), "SHORTEST 2 ACYCLIC PATHS")
        assertEquals(createSql(_.printGraphPathPrefix(SqlGraphPathPrefix.ShortestGroups(None, None, false))), "SHORTEST GROUPS")
        assertEquals(createSql(_.printGraphPathPrefix(SqlGraphPathPrefix.ShortestGroups(Some(num(3)), Some(SqlGraphPathMode.Walk), true))), "SHORTEST 3 WALK PATHS GROUPS")

    test("named graph pattern with prefix"):
        assertEquals(
            createSql(_.printGraphPattern(SqlGraphPattern(Some("p"), Some(SqlGraphPathPrefix.AnyShortest(None, false)), vertex("a")))),
            """"p" = ANY SHORTEST ("a")"""
        )

    test("parenthesized path pattern"):
        assertEquals(
            createSql(_.printGraphPatternTerm(SqlGraphPatternTerm.Parenthesized(None, None, vertex("a"), None))),
            """(("a"))"""
        )
        assertEquals(
            createSql(_.printGraphPatternTerm(SqlGraphPatternTerm.Parenthesized(
                Some("s"),
                Some(SqlGraphPathPrefix.Mode(SqlGraphPathMode.Walk, false)),
                SqlGraphPatternTerm.Concatenation(vertex("a"), vertex("b")),
                Some(gt(col("x"), 0))
            ))),
            """("s" = WALK ("a") ("b") WHERE "x" > 0)"""
        )

    test("simplified path pattern delimiters"):
        def simp(d: SqlGraphSimplifiedDirection): String =
            createSql(_.printGraphSimplifiedPattern(SqlGraphSimplifiedPattern(d, SqlGraphSimplifiedTerm.Label("L"))))
        assertEquals(simp(SqlGraphSimplifiedDirection.Left), """<-/"L"/-""")
        assertEquals(simp(SqlGraphSimplifiedDirection.Undirected), """~/"L"/~""")
        assertEquals(simp(SqlGraphSimplifiedDirection.Right), """-/"L"/->""")
        assertEquals(simp(SqlGraphSimplifiedDirection.LeftOrUndirected), """<~/"L"/~""")
        assertEquals(simp(SqlGraphSimplifiedDirection.UndirectedOrRight), """~/"L"/~>""")
        assertEquals(simp(SqlGraphSimplifiedDirection.LeftOrRight), """<-/"L"/->""")
        assertEquals(simp(SqlGraphSimplifiedDirection.AnyDirection), """-/"L"/-""")

    test("simplified contents forms"):
        def s(node: SqlGraphSimplifiedTerm): String = createSql(_.printGraphSimplifiedTerm(node))
        val a = SqlGraphSimplifiedTerm.Label("A")
        val b = SqlGraphSimplifiedTerm.Label("B")
        assertEquals(s(a), """"A"""")
        assertEquals(s(SqlGraphSimplifiedTerm.Parenthesized(a)), """("A")""")
        assertEquals(s(SqlGraphSimplifiedTerm.Negation(a)), """!"A"""")
        assertEquals(s(SqlGraphSimplifiedTerm.Override(SqlGraphSimplifiedDirection.Left, a)), """<"A"""")
        assertEquals(s(SqlGraphSimplifiedTerm.Override(SqlGraphSimplifiedDirection.Undirected, a)), """~"A"""")
        assertEquals(s(SqlGraphSimplifiedTerm.Override(SqlGraphSimplifiedDirection.Right, a)), """"A">""")
        assertEquals(s(SqlGraphSimplifiedTerm.Override(SqlGraphSimplifiedDirection.LeftOrUndirected, a)), """<~"A"""")
        assertEquals(s(SqlGraphSimplifiedTerm.Override(SqlGraphSimplifiedDirection.UndirectedOrRight, a)), """~"A">""")
        assertEquals(s(SqlGraphSimplifiedTerm.Override(SqlGraphSimplifiedDirection.LeftOrRight, a)), """<"A">""")
        assertEquals(s(SqlGraphSimplifiedTerm.Override(SqlGraphSimplifiedDirection.AnyDirection, a)), """-"A"""")
        assertEquals(s(SqlGraphSimplifiedTerm.Conjunction(a, b)), """"A" & "B"""")
        assertEquals(s(SqlGraphSimplifiedTerm.Concatenation(a, b)), """"A" "B"""")
        assertEquals(s(SqlGraphSimplifiedTerm.Quantified(a, SqlGraphQuantifier.Asterisk)), """"A"*""")
        assertEquals(s(SqlGraphSimplifiedTerm.Questioned(a)), """"A"?""")
        assertEquals(s(SqlGraphSimplifiedTerm.Union(a, b)), """"A" | "B"""")
        assertEquals(s(SqlGraphSimplifiedTerm.Alternation(a, b)), """"A" |+| "B"""")

    test("simplified contents precedence"):
        def s(node: SqlGraphSimplifiedTerm): String = createSql(_.printGraphSimplifiedTerm(node))
        val a = SqlGraphSimplifiedTerm.Label("A")
        val b = SqlGraphSimplifiedTerm.Label("B")
        val c = SqlGraphSimplifiedTerm.Label("C")
        assertEquals(
            s(SqlGraphSimplifiedTerm.Conjunction(SqlGraphSimplifiedTerm.Concatenation(a, b), c)),
            """("A" "B") & "C""""
        )
        assertEquals(
            s(SqlGraphSimplifiedTerm.Concatenation(a, SqlGraphSimplifiedTerm.Union(b, c))),
            """"A" ("B" | "C")"""
        )
        assertEquals(
            s(SqlGraphSimplifiedTerm.Quantified(SqlGraphSimplifiedTerm.Conjunction(a, b), SqlGraphQuantifier.Asterisk)),
            """("A" & "B")*"""
        )
        assertEquals(
            s(SqlGraphSimplifiedTerm.Negation(SqlGraphSimplifiedTerm.Override(SqlGraphSimplifiedDirection.Left, a))),
            """!(<"A")"""
        )

    test("simplified same-operator chains stay flat"):
        def s(node: SqlGraphSimplifiedTerm): String = createSql(_.printGraphSimplifiedTerm(node))
        val a = SqlGraphSimplifiedTerm.Label("A")
        val b = SqlGraphSimplifiedTerm.Label("B")
        val c = SqlGraphSimplifiedTerm.Label("C")
        assertEquals(s(SqlGraphSimplifiedTerm.Union(SqlGraphSimplifiedTerm.Union(a, b), c)), """"A" | "B" | "C"""")
        assertEquals(s(SqlGraphSimplifiedTerm.Alternation(SqlGraphSimplifiedTerm.Alternation(a, b), c)), """"A" |+| "B" |+| "C"""")

    test("simplified pattern term"):
        assertEquals(
            createSql(_.printGraphPatternTerm(SqlGraphPatternTerm.Simplified(
                SqlGraphSimplifiedPattern(SqlGraphSimplifiedDirection.Right, SqlGraphSimplifiedTerm.Label("L"))
            ))),
            """-/"L"/->"""
        )

    test("graph element predicates"):
        def p(part: SqlGraphElementPredicatePart): String =
            createSql(_.printExpr(SqlExpr.GraphElementPredicate(part)))
        assertEquals(p(SqlGraphElementPredicatePart.Directed("e", false)), """"e" IS DIRECTED""")
        assertEquals(p(SqlGraphElementPredicatePart.Directed("e", true)), """"e" IS NOT DIRECTED""")
        assertEquals(p(SqlGraphElementPredicatePart.Labeled("e", SqlGraphLabel.Label("L"), false)), """"e" IS LABELED "L"""")
        assertEquals(p(SqlGraphElementPredicatePart.SourceOf("v", "e", false)), """"v" IS SOURCE OF "e"""")
        assertEquals(p(SqlGraphElementPredicatePart.DestinationOf("v", "e", true)), """"v" IS NOT DESTINATION OF "e"""")
        assertEquals(p(SqlGraphElementPredicatePart.Bound("e", None, false)), """"e" IS BOUND""")
        assertEquals(p(SqlGraphElementPredicatePart.Bound("e", Some("b"), false)), """"e" IS BOUND AS "b"""")
        assertEquals(p(SqlGraphElementPredicatePart.AllDifferent(nel("a", "b"))), """ALL_DIFFERENT("a", "b")""")
        assertEquals(p(SqlGraphElementPredicatePart.Same(nel("a", "b"))), """SAME("a", "b")""")
        assertEquals(p(SqlGraphElementPredicatePart.PropertyExists("e", "p")), """PROPERTY_EXISTS("e", "p")""")

    test("path order ordering item"):
        assertEquals(createSql(_.printOrderingItem(SqlOrderingItem.PathOrder(None))), "PATH ORDER ASC")
        assertEquals(createSql(_.printOrderingItem(SqlOrderingItem.PathOrder(Some(SqlOrdering.Desc)))), "PATH ORDER DESC")

    test("graph table with keep"):
        val g = graph(vertex("a")).copy(keep = Some(SqlGraphPathPrefix.Mode(SqlGraphPathMode.Trail, true)))
        assertEquals(
            createSql(_.printTable(g)),
            lines(
                "GRAPH_TABLE(",
                """    "g"""",
                "    MATCH",
                """        ("a")""",
                "    KEEP TRAIL PATHS",
                "    COLUMNS(",
                """        "x"""",
                "    )",
                ")"
            )
        )

    test("graph table without columns"):
        val g = graph(vertex("a")).copy(columns = Nil)
        assertEquals(
            createSql(_.printTable(g)),
            lines(
                "GRAPH_TABLE(",
                """    "g"""",
                "    MATCH",
                """        ("a")""",
                ")"
            )
        )