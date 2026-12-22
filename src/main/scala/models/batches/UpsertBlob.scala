package com.sneaksanddata.arcane.framework
package models.batches

import models.queries.{
  MergeQuery,
  MergeQueryCommons,
  OverwriteQuery,
  OverwriteReplaceQuery,
  WhenMatchedUpdate,
  WhenNotMatchedInsert
}
import models.schemas.{ArcaneSchema, MergeKeyField, VersionField}
import models.settings.{EmptyTablePropertiesSettings, TableFormat, TablePropertiesSettings}
import services.merging.query.DefaultMergeQueryGenerator

object UpsertBlobMergeQuery:
  private def updateSegment(cols: Seq[String]): WhenMatchedUpdate = new WhenMatchedUpdate {
    override val segmentCondition: Option[String] = Some(
      s"${MergeQueryCommons.SOURCE_ALIAS}.${VersionField.name} > ${MergeQueryCommons.TARGET_ALIAS}.${VersionField.name}"
    )
    override val columns: Seq[String] = cols
  }

  private def insertSegment(cols: Seq[String]): WhenNotMatchedInsert = new WhenNotMatchedInsert {
    override val columns: Seq[String]             = cols
    override val segmentCondition: Option[String] = None
  }

  private val generator = DefaultMergeQueryGenerator(
    mergeKeyField = MergeKeyField.name,
    deleteSegment = None,
    updateSegment = updateSegment,
    insertSegment = insertSegment,
    isMergeKeyColumn = _.equalsIgnoreCase(MergeKeyField.name)
  )

  def empty: MergeQuery = generator.empty

  def apply(
      targetName: String,
      sourceQuery: String,
      partitionFields: Seq[String],
      columns: Seq[String]
  ): MergeQuery = generator(targetName, sourceQuery, partitionFields, columns)

object UpsertBlobBackfillQuery:
  def apply(targetName: String, sourceQuery: String, tablePropertiesSettings: TablePropertiesSettings): OverwriteQuery =
    OverwriteReplaceQuery(sourceQuery, targetName, tablePropertiesSettings)

class UpsertBlobMergeBatch(
    batchName: String,
    batchSchema: ArcaneSchema,
    targetName: String,
    tablePropertiesSettings: TablePropertiesSettings
) extends StagedVersionedBatch
    with MergeableBatch:
  override type Query = MergeQuery

  override val name: String            = batchName
  override val schema: ArcaneSchema    = batchSchema
  override val targetTableName: String = targetName

  override def reduceExpr: String =
    // for merge query, we must carry over deletions so they can be applied in a MERGE statement by MatchedAppendOnlyDelete
    s"""SELECT * FROM (
       | SELECT * FROM $name ORDER BY ROW_NUMBER() OVER (PARTITION BY ${MergeKeyField.name} ORDER BY ${VersionField.name} DESC) FETCH FIRST 1 ROWS WITH TIES
       |)""".stripMargin

  override val completedWatermarkValue: Option[String] = None

  override val batchQuery: MergeQuery =
    if schema.isEmpty then UpsertBlobMergeQuery.empty
    else
      UpsertBlobMergeQuery(
        targetName = targetName,
        sourceQuery = reduceExpr,
        partitionFields = Seq.empty,
        columns = schema.map(f => f.name)
      )

object UpsertBlobMergeBatch:
  def apply(
      batchName: String,
      batchSchema: ArcaneSchema,
      targetName: String,
      tablePropertiesSettings: TablePropertiesSettings
  ): UpsertBlobMergeBatch =
    new UpsertBlobMergeBatch(
      batchName,
      batchSchema,
      targetName,
      tablePropertiesSettings
    )

class UpsertBlobWatermarkOnlyBatch(
    targetName: String,
    watermarkValue: String
) extends WatermarkOnlyBatch:
  override type Query = MergeQuery

  override val name: String            = "watermark"
  override val schema: ArcaneSchema    = ArcaneSchema.empty()
  override val targetTableName: String = targetName

  override def reduceExpr: String = ""

  override val completedWatermarkValue: Option[String] = Some(watermarkValue)

  override val batchQuery: MergeQuery = UpsertBlobMergeQuery.empty

object UpsertBlobWatermarkOnlyBatch:
  def apply(
      targetName: String,
      watermarkValue: String
  ): UpsertBlobWatermarkOnlyBatch = new UpsertBlobWatermarkOnlyBatch(targetName, watermarkValue)
