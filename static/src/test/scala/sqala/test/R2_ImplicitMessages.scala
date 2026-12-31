package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.*
import sqala.static.dsl.given
import sqala.static.dsl.statement.query.*
import sqala.static.dsl.table.*

/**
 * `MATCH_RECOGNIZE` conversion constraints: only table and query
 * sources expose the recognized row type, and invalid pattern clauses
 * report semantic errors.
 */
class R2_ImplicitMessages extends munit.FunSuite:
    private def check(errors: String, msg: String): Unit =
        assert(errors.contains(msg), s"expected message: $msg")

    test("recognize source conversions report their constraints"):
        assert(compileErrors("summon[AsRecognize[Thread]]").nonEmpty)
        summon[AsRecognize[Table[Event]]]
        summon[AsRecognize[Query[Event]]]

    test("recognize partition conversions reject non-expression keys"):
        val errors = compileErrors("""QueryCompiler.compile(from(tableRef[Event].matchRecognize(s =>
            s.partitionBy(e => new Thread)
                .define(d => (a = true))
                .pattern(p => p.a)
                .measures(d => (m = d.a.id))
        )))""")
        check(errors, "Expression of type java.lang.Thread cannot be converted to a SQL value for `partitionBy`")

    test("recognize sort conversions reject non-expression keys"):
        val errors = compileErrors("""QueryCompiler.compile(from(tableRef[Event].matchRecognize(s =>
            s.sortBy(e => new Thread)
                .define(d => (a = true))
                .pattern(p => p.a)
                .measures(d => (m = d.a.id))
        )))""")
        check(errors, "Expression of type java.lang.Thread cannot be converted to a SQL value for `sortBy`")