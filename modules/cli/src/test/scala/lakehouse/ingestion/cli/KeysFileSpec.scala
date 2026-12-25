package lakehouse.ingestion.cli

import java.nio.charset.StandardCharsets.{ISO_8859_1, UTF_8}
import java.nio.file.{Files, Path}

import lakehouse.ingestion.core.config.{Loaded, Source}
import org.scalatest.EitherValues
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

/**
 * The file of the keys of an erasure (`erase --keys-file`; ADR-0035): what it is read as, and
 * that what is wrong with it is said by the number of a line and never by what the line has.
 */
final class KeysFileSpec extends AnyFunSuite with Matchers with EitherValues {

  private val work = Files.createTempDirectory("keys-file-")

  private def source(keys: String): Source =
    Source.load(
      "crm.customers.yaml",
      s"""id: crm.customers
         |connector: { type: file, path: customers, format: csv }
         |load: { mode: new_files }
         |keys: [$keys]
         |targets: { bronze: { table: bronze/crm/customers } }
         |""".stripMargin
    ) match {
      case Right(Loaded(source, _)) => source
      case Left(errors) => fail(errors.toChain.toList.map(_.message).mkString("; "))
    }

  private def file(text: String): Path =
    Files.write(Files.createTempFile(work, "keys-", ".csv"), text.getBytes(UTF_8))

  private val Anna = "anna-7f3a9c"

  test("a file of keys has a line that names the columns of the key, and a key a line") {
    val one = KeysFile.read(file(s"id\n$Anna\nbob-51e0d2\n$Anna\n"), source("id")).value
    // Each key once, and nothing of them said.
    one.size shouldBe 2L
    one.toString should (include("2 keys") and not include Anna)
    // With no line at its end, with the ends of line of another system, and with the mark
    // that some programs start a file of UTF-8 with.
    KeysFile.read(file(s"id\r\n$Anna\r\nbob"), source("id")).value.size shouldBe 2L
    KeysFile.read(file(s"\uFEFFID\n$Anna\n"), source("id")).value.size shouldBe 1L
  }

  test("the values of a key of several columns are told by the names of the first line") {
    val customers = source("country, id")
    // In the order of the file, which is not that of the configuration.
    val swapped = KeysFile.read(file(s"id,country\n$Anna,es\n$Anna,pt\n"), customers).value
    swapped.size shouldBe 2L
    KeysFile.read(file(s"Country , ID\nes,$Anna\n"), customers).value.size shouldBe 1L
    // A key is said by its line, whatever the engine comes to say of it: the first is on line 2.
    swapped.said(1) shouldBe "the key of line 2"
    swapped.said(2) shouldBe "the key of line 3"
    // A value with a comma, or a quote, is between quotes, and is the value without them.
    KeysFile.fields("es,\"7, rue \"\"A\"\"\",x").value shouldBe
      Vector("es", "7, rue \"A\"", "x")
    KeysFile.fields("es,,").value shouldBe Vector("es", "", "")
    KeysFile.fields(" es ").value shouldBe Vector(" es ")
  }

  test("what is wrong with a file of keys is said by its line, and never by a value") {
    val customers = source("country, id")
    def refused(text: String, of: Source = customers): String = {
      val why = KeysFile.read(file(text), of).left.value
      why should not include Anna
      why
    }

    KeysFile.read(work.resolve("no-such-file.csv"), customers).left.value shouldBe
      "names a file that is not there"
    KeysFile
      .read(Files.write(work.resolve("latin.csv"), "id\nañ\n".getBytes(ISO_8859_1)), source("id"))
      .left
      .value shouldBe "names a file that is not text of UTF-8"
    refused("") shouldBe "is empty: its first line names the columns of the key of the source"
    // The first line is the names of the columns of the key: a key there is no name.
    refused(s"$Anna,es\n") shouldBe
      "names 2 columns in its first line, which are not the columns of the key of the source, " +
      "each once (country, id)"
    refused(s"id\n$Anna\n") should startWith("names 1 column in its first line, which are not")
    refused(s"id,id\n$Anna,es\n") should startWith("names 2 columns in its first line")
    refused(s"id,country\n$Anna,es\n$Anna\n") shouldBe
      "line 3 has 1 value, and its first line names 2"
    refused(s"id,country\n$Anna,es,more\n") shouldBe
      "line 2 has 3 values, and its first line names 2"
    refused("id,country\n\"" + Anna + ",es\n") shouldBe "line 2 has a quote that is not closed"
    refused("id,country\n\"" + Anna + "\"x,es\n") shouldBe
      "line 2 has text after the quote that closes a value"
    refused("id,country\n" + Anna + "\"x,es\n") shouldBe
      "line 2 has a quote in a value that is not between quotes"
    // What the engine refuses of the keys, it says by the line of each.
    refused(s"id,country\n$Anna,es\n$Anna,\n") should
      startWith("the key of line 3 has no value for a column of the key of crm.customers")
    refused("id,country\n") should
      startWith("no key was given, and an erasure is of one key or more")
    refused("id\nx\n", source("")) should startWith("names 1 column in its first line")
  }
}
