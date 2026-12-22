package com.sneaksanddata.arcane.framework
package services.merging.query

import models.queries.{MergeQueryCommons, RenderedQuery}
import models.schemas.{ArcaneSchema, MergeKeyField, VersionField}
import utils.QueryTemplateRenderer

/** Renders a user-supplied merge-query template (see `docs/delete_insert.md`) into a `RenderedQuery` for a staged
  * batch.
  *
  * Unlike `MergeQueryGenerator`, this generator does not need `sourceQuery`/`partitionFields`: the user's `template` is
  * expected to already contain the full `MERGE` statement, including the `USING (...)` subquery and all `WHEN` clauses.
  * Only the `sink`/`batch` table names and the batch schema (for the `sink_fields` list) are supplied per-batch.
  *
  * @param template
  *   the raw query template text; see `QueryTemplateRenderer` for the supported `{{...}}` syntax.
  */
final case class CustomTemplateMergeQueryGenerator(template: String):

  /** Renders the template for a non-empty batch.
    *
    * @param targetName
    *   full name of the sink (target) table, exposed to the template as `sink`.
    * @param batchName
    *   name of the staging (batch) table, exposed to the template as `batch`.
    * @param schema
    *   batch schema; its field names are exposed to the template as the `sink_fields` list. The `MergeKeyField`/
    *   `VersionField` synthetic columns that `InsertUpdateDeleteSource` unconditionally injects into every batch schema
    *   are excluded here: a custom-template "delete-insert" sink table (see `docs/delete_insert.md`'s SAP inventory
    *   example) has no such columns, so leaking them into `sink_fields` would make an
    *   `insert ({{sink_fields}}) values (...)` clause reference non-existent target columns.
    */
  def apply(targetName: String, batchName: String, schema: ArcaneSchema): RenderedQuery =
    val sinkFields = schema
      .filterNot(f => f.name.equalsIgnoreCase(MergeKeyField.name) || f.name.equalsIgnoreCase(VersionField.name))
      .map(_.name)
    val variables = Map(
      "sink"         -> targetName,
      "batch"        -> batchName,
      "sink_alias"   -> MergeQueryCommons.TARGET_ALIAS,
      "batch_alias"  -> MergeQueryCommons.SOURCE_ALIAS,
      "source_alias" -> MergeQueryCommons.SOURCE_ALIAS,
      // allows `{{sink_fields}}` to be used as a plain comma-joined column list, in addition to the `lists` entry
      // below that drives the `{{"...$sink_field..." for sink_field in sink_fields}}` loop construct.
      "sink_fields" -> sinkFields.mkString(", ")
    )
    val lists = Map("sink_fields" -> sinkFields)
    RenderedQuery(QueryTemplateRenderer.render(template, variables, lists))

object CustomTemplateMergeQueryGenerator:

  /** Placeholder rendered query for watermark-only (empty) batches, mirroring `DefaultMergeQueryGenerator.empty`. */
  val empty: RenderedQuery = RenderedQuery("")
