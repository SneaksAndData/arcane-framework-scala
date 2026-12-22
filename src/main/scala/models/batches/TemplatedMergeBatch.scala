package com.sneaksanddata.arcane.framework
package models.batches

import models.queries.RenderedQuery
import models.schemas.ArcaneSchema
import services.merging.query.CustomTemplateMergeQueryGenerator

/** Staged batch whose merge query is produced by rendering a user-supplied custom template (see `docs/delete_insert.md`
  * and `services.merging.query.CustomTemplateMergeQueryGenerator`), instead of the built-in
  * `MergeQuery`/`MergeQuerySegment` composition used by `StagedVersionedBatch`'s other implementations.
  *
  * Unlike the `InsertUpdateDeleteSource`-bound batch types, this batch does not require a surrogate merge key or
  * version field to be present in `batchSchema`: the whole `MERGE` statement, including deduplication and matching
  * semantics, is defined by `template`.
  *
  * @param batchName
  *   name of the staging table that holds the batch data
  * @param batchSchema
  *   schema of the staging table, used to resolve the `sink_fields` template list
  * @param targetName
  *   name of the table to merge data into
  * @param template
  *   the raw merge-query template text to render for this batch
  */
class TemplatedMergeBatch(
    batchName: String,
    batchSchema: ArcaneSchema,
    targetName: String,
    template: String
) extends StagedVersionedBatch
    with MergeableBatch:

  override type Query = RenderedQuery

  override val name: String            = batchName
  override val schema: ArcaneSchema    = batchSchema
  override val targetTableName: String = targetName

  // the template's `USING (...)` subquery fully defines how batch rows are read and deduplicated; there is no
  // separate reduce step to express here.
  override def reduceExpr: String = ""

  override val batchQuery: RenderedQuery =
    if schema.isEmpty then CustomTemplateMergeQueryGenerator.empty
    else CustomTemplateMergeQueryGenerator(template)(targetName, batchName, schema)

  override val completedWatermarkValue: Option[String] = None

object TemplatedMergeBatch:
  def apply(
      batchName: String,
      batchSchema: ArcaneSchema,
      targetName: String,
      template: String
  ): TemplatedMergeBatch =
    new TemplatedMergeBatch(batchName, batchSchema, targetName, template)

/** Watermark-only batch for the custom-template merge path.
  *
  * @param targetName
  *   name of the table the batch would merge data into
  * @param watermarkValue
  *   serialized watermark value carried by this (otherwise empty) batch
  */
class TemplatedWatermarkOnlyBatch(
    targetName: String,
    watermarkValue: String
) extends WatermarkOnlyBatch:

  override type Query = RenderedQuery

  override val name: String            = "watermark"
  override val schema: ArcaneSchema    = ArcaneSchema.empty()
  override val targetTableName: String = targetName

  override def reduceExpr: String = ""

  override val batchQuery: RenderedQuery = CustomTemplateMergeQueryGenerator.empty

  override val completedWatermarkValue: Option[String] = Some(watermarkValue)

object TemplatedWatermarkOnlyBatch:
  def apply(targetName: String, watermarkValue: String): TemplatedWatermarkOnlyBatch =
    new TemplatedWatermarkOnlyBatch(targetName, watermarkValue)
