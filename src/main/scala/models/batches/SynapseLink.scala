package com.sneaksanddata.arcane.framework
package models.batches

import models.queries.{
  MergeQuery,
  MergeQueryCommons,
  OverwriteQuery,
  OverwriteReplaceQuery,
  WhenMatchedDelete,
  WhenMatchedUpdate,
  WhenNotMatchedInsert
}
import models.schemas.{ArcaneSchema, VersionField}
import models.settings.{EmptyTablePropertiesSettings, TablePropertiesSettings}
import services.merging.query.DefaultMergeQueryGenerator

object SynapseLinkMergeQuery:
  private def deleteSegment: WhenMatchedDelete = new WhenMatchedDelete {
    override val segmentCondition: Option[String] = Some(
      s"coalesce(${MergeQueryCommons.SOURCE_ALIAS}.IsDelete, false) = true"
    )
  }

  private def updateSegment(cols: Seq[String]): WhenMatchedUpdate = new WhenMatchedUpdate {
    override val segmentCondition: Option[String] = Some(
      s"coalesce(${MergeQueryCommons.SOURCE_ALIAS}.IsDelete, false) = false AND ${MergeQueryCommons.SOURCE_ALIAS}.${VersionField.name} > ${MergeQueryCommons.TARGET_ALIAS}.${VersionField.name}"
    )
    override val columns: Seq[String] = cols
  }

  private def insertSegment(cols: Seq[String]): WhenNotMatchedInsert = new WhenNotMatchedInsert {
    override val columns: Seq[String] = cols
    override val segmentCondition: Option[String] = Some(
      s"coalesce(${MergeQueryCommons.SOURCE_ALIAS}.IsDelete, false) = false"
    )
  }

  private def generator(mergeKey: String): DefaultMergeQueryGenerator = DefaultMergeQueryGenerator(
    mergeKeyField = mergeKey,
    deleteSegment = Some(deleteSegment),
    updateSegment = updateSegment,
    insertSegment = insertSegment,
    isMergeKeyColumn = _ == mergeKey
  )

  def empty: MergeQuery = generator("").empty

  def apply(
      targetName: String,
      sourceQuery: String,
      partitionFields: Seq[String],
      mergeKey: String,
      columns: Seq[String]
  ): MergeQuery = generator(mergeKey)(targetName, sourceQuery, partitionFields, columns)

object SynapseLinkBackfillQuery:
  def apply(targetName: String, sourceQuery: String, tablePropertiesSettings: TablePropertiesSettings): OverwriteQuery =
    OverwriteReplaceQuery(sourceQuery, targetName, tablePropertiesSettings)

class SynapseLinkMergeBatch(
    batchName: String,
    batchSchema: ArcaneSchema,
    targetName: String,
    tablePropertiesSettings: TablePropertiesSettings,
    mergeKey: String
) extends StagedVersionedBatch
    with MergeableBatch:
  override type Query = MergeQuery

  override val name: String            = batchName
  override val schema: ArcaneSchema    = batchSchema
  override val targetTableName: String = targetName

  override def reduceExpr: String =
    // for merge query, we must carry over deletions so they can be applied in a MERGE statement by MatchedAppendOnlyDelete
    s"""SELECT * FROM (
       | SELECT * FROM $name ORDER BY ROW_NUMBER() OVER (PARTITION BY ${schema.mergeKey.name} ORDER BY ${VersionField.name} DESC) FETCH FIRST 1 ROWS WITH TIES
       |)""".stripMargin

  override val batchQuery: MergeQuery =
    if schema.isEmpty then SynapseLinkMergeQuery.empty
    else
      SynapseLinkMergeQuery(
        targetName = targetName,
        sourceQuery = reduceExpr,
        partitionFields = Seq.empty,
        mergeKey = mergeKey,
        columns = schema.map(f => f.name)
      )

  override val completedWatermarkValue: Option[String] = None

/** Watermark-only batch
  */
class SynapseLinkWatermarkOnlyBatch(
    watermarkValue: String,
    targetName: String
) extends WatermarkOnlyBatch:
  override type Query = MergeQuery

  override val name: String            = "watermark"
  override val schema: ArcaneSchema    = ArcaneSchema.empty()
  override val targetTableName: String = targetName

  override def reduceExpr: String = ""

  override val batchQuery: MergeQuery = SynapseLinkMergeQuery.empty

  override val completedWatermarkValue: Option[String] = Some(watermarkValue)

object SynapseLinkWatermarkOnlyBatch:
  def apply(
      watermarkValue: String,
      targetName: String
  ): SynapseLinkWatermarkOnlyBatch =
    new SynapseLinkWatermarkOnlyBatch(
      watermarkValue,
      targetName
    )

object SynapseLinkMergeBatch:
  def apply(
      batchName: String,
      batchSchema: ArcaneSchema,
      targetName: String,
      tablePropertiesSettings: TablePropertiesSettings
  ): SynapseLinkMergeBatch =
    new SynapseLinkMergeBatch(
      batchName,
      batchSchema,
      targetName,
      tablePropertiesSettings,
      batchSchema.mergeKey.name
    )
