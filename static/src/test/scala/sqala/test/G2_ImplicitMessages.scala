package sqala.test

import sqala.static.compiler.*
import sqala.static.dsl.given
import sqala.static.dsl.table.*

/**
 * Graph schema construction constraints: labels must be given as a
 * named tuple, while an empty label tuple is accepted.
 */
class G2_ImplicitMessages extends munit.FunSuite:
    test("graph schema rejects a non named-tuple label schema"):
        assert(compileErrors("""createGraph("g")(Thread)""").nonEmpty)

    test("graph schema accepts empty tuples"):
        createGraph("g")(EmptyTuple)