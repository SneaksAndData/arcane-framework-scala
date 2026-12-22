package com.sneaksanddata.arcane.framework
package services.merging.query

import exceptions.FatalStreamFailException
import models.queries.MergeQueryCommons
import utils.QueryTemplateRenderer

import io.trino.sql.parser.{ParsingException, SqlParser}
import io.trino.sql.tree.Merge

/** Result of validating a custom merge-query template (see `docs/delete_insert.md`).
  *
  * This is a plain, side-effect-free ADT (as opposed to an exception) because a rejected template is expected,
  * caller-recoverable user input, not a framework bug.
  */
sealed trait MergeQueryValidationResult

object MergeQueryValidationResult:
  /** The template renders to a syntactically valid, single `MERGE` statement. */
  case object Valid extends MergeQueryValidationResult

  /** The template is rejected, either because it doesn't render to a single `MERGE` statement, or because rendering
    * itself failed (unknown variable, malformed `{{...}}` expression).
    *
    * @param reason
    *   human-readable explanation, suitable for surfacing to the user who authored the template.
    */
  case class Invalid(reason: String) extends MergeQueryValidationResult

/** Validates and sanitizes user-supplied merge-query templates (`queryGenerator.custom.template`, see
  * `docs/delete_insert.md` and [[CustomTemplateMergeQueryGenerator]]).
  *
  * The template is rendered with synthetic placeholder values (standing in for the real per-batch `sink`/`batch`/
  * schema values supplied at merge time) and the resulting SQL text is parsed with the Trino grammar
  * (`io.trino.sql.parser.SqlParser`). A template is only valid if it renders to parseable SQL whose root statement is a
  * `MERGE` (`io.trino.sql.tree.Merge`).
  *
  * This doubles as sanitization: the Trino `MERGE` grammar has no production that allows a second statement, a
  * `DROP`/`CREATE`/`TRUNCATE` statement, or any other DDL/multi-statement payload to appear where a `MERGE` is
  * expected, so rejecting anything that isn't parsed as a single `Merge` AST node is sufficient to block such input
  * without a keyword blocklist.
  *
  * This object is a pure function usable both by the framework's own fail-fast bootstrap check
  * (`DefaultStreamBootstrapper`) and by external tooling (e.g. an admission webhook) with no ZIO environment required.
  */
object MergeQueryTemplateValidator:

  // Synthetic per-batch values used to render the template for validation purposes only; chosen to exercise both
  // plain `{{var}}` substitution and the `{{"..." for x in sink_fields}}` loop construct (hence >= 2 entries). This
  // must mirror exactly the variable set `CustomTemplateMergeQueryGenerator` supplies at real render time: any
  // variable accepted here but not by the generator would let an invalid template pass validation yet still fail
  // when a batch is actually merged.
  private val placeholderVariables: Map[String, String] = Map(
    "sink"         -> "validation_sink",
    "batch"        -> "validation_batch",
    "sink_alias"   -> MergeQueryCommons.TARGET_ALIAS,
    "batch_alias"  -> MergeQueryCommons.SOURCE_ALIAS,
    "source_alias" -> MergeQueryCommons.SOURCE_ALIAS,
    "sink_fields"  -> "col_a, col_b"
  )

  private val placeholderSinkFields: Seq[String] = Seq("col_a", "col_b")

  private val placeholderLists: Map[String, Seq[String]] = Map("sink_fields" -> placeholderSinkFields)

  private val parser = new SqlParser()

  /** Validates a raw merge-query template.
    *
    * @param template
    *   the raw template text, as supplied to `queryGenerator.custom.template` / [[CustomTemplateMergeQueryGenerator]].
    * @return
    *   [[MergeQueryValidationResult.Valid]] if the template renders to a single `MERGE` statement, otherwise
    *   [[MergeQueryValidationResult.Invalid]] with a human-readable reason. Never throws.
    */
  def validate(template: String): MergeQueryValidationResult =
    try
      val renderedQuery = QueryTemplateRenderer.render(template, placeholderVariables, placeholderLists)
      parser.createStatement(renderedQuery) match
        case _: Merge => MergeQueryValidationResult.Valid
        case other =>
          MergeQueryValidationResult.Invalid(
            s"Query template must render to a single MERGE statement, but got a ${other.getClass.getSimpleName} statement instead."
          )
    catch
      case e: ParsingException =>
        MergeQueryValidationResult.Invalid(s"Query template renders to invalid SQL: ${e.getMessage}")
      case e: FatalStreamFailException =>
        MergeQueryValidationResult.Invalid(s"Query template could not be rendered: ${e.message}")
