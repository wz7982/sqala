package sqala.test

import scala.compiletime.testing.typeCheckErrors

class A20_Nullable extends munit.FunSuite:
    test("Option.? exposes optional fields and flattens nested Option fields"):
        val errors = typeCheckErrors("""import sqala.static.dsl.*
case class NullableItem(id: Int, title: String, name: Option[String])
val item: Option[NullableItem] = None
val id: Option[Int] = item.?.id
val title: Option[String] = item.?.title
val name: Option[String] = item.?.name
""")
        assertEquals(errors, Nil)