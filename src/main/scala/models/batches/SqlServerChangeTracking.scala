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
import models.schemas.{ArcaneSchema, MergeKeyField, VersionField}
import models.settings.{EmptyTablePropertiesSettings, TablePropertiesSettings}
import services.merging.query.DefaultMergeQueryGenerator

object SqlServerChangeTrackingMergeQuery:
  private def deleteSegment: WhenMatchedDelete = new WhenMatchedDelete {
    override val segmentCondition: Option[String] = Some(
      s"${MergeQueryCommons.SOURCE_ALIAS}.SYS_CHANGE_OPERATION = 'D'"
    )
  }

  private def updateSegment(cols: Seq[String]): WhenMatchedUpdate = new WhenMatchedUpdate {
    override val segmentCondition: Option[String] = Some(
      s"${MergeQueryCommons.SOURCE_ALIAS}.SYS_CHANGE_OPERATION != 'D' AND ${MergeQueryCommons.SOURCE_ALIAS}.${VersionField.name} > ${MergeQueryCommons.TARGET_ALIAS}.${VersionField.name}"
    )
    override val columns: Seq[String] = cols
  }

  private def insertSegment(cols: Seq[String]): WhenNotMatchedInsert = new WhenNotMatchedInsert {
    override val columns: Seq[String] = cols
    override val segmentCondition: Option[String] = Some(
      s"${MergeQueryCommons.SOURCE_ALIAS}.SYS_CHANGE_OPERATION != 'D'"
    )
  }

  private val generator = DefaultMergeQueryGenerator(
    mergeKeyField = MergeKeyField.name,
    deleteSegment = Some(deleteSegment),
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

object SqlServerChangeTrackingBackfillQuery:
  def apply(targetName: String, sourceQuery: String, tablePropertiesSettings: TablePropertiesSettings): OverwriteQuery =
    OverwriteReplaceQuery(sourceQuery, targetName, tablePropertiesSettings)

class SqlServerChangeTrackingMergeBatch(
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
    s"""SELECT * FROM (
     |SELECT * FROM $name ORDER BY ROW_NUMBER() OVER (PARTITION BY ${MergeKeyField.name} ORDER BY ${VersionField.name} DESC) FETCH FIRST 1 ROWS WITH TIES
     |)""".stripMargin

  override val batchQuery: MergeQuery =
    if schema.isEmpty then SqlServerChangeTrackingMergeQuery.empty
    else
      SqlServerChangeTrackingMergeQuery(
        targetName = targetName,
        sourceQuery = reduceExpr,
        partitionFields = Seq.empty,
        columns = schema.map(f => f.name)
      )

  override val completedWatermarkValue: Option[String] = None

object SqlServerChangeTrackingMergeBatch:
  def apply(
      batchName: String,
      batchSchema: ArcaneSchema,
      targetName: String,
      tablePropertiesSettings: TablePropertiesSettings
  ): SqlServerChangeTrackingMergeBatch =
    new SqlServerChangeTrackingMergeBatch(
      batchName,
      batchSchema,
      targetName,
      tablePropertiesSettings
    )

class SqlServerChangeTrackingWatermarkOnlyBatch(
    targetName: String,
    watermarkValue: String
) extends WatermarkOnlyBatch:

  override type Query = MergeQuery

  override val name: String            = "watermark"
  override val schema: ArcaneSchema    = ArcaneSchema.empty()
  override val targetTableName: String = targetName

  override def reduceExpr: String = ""

  override val batchQuery: MergeQuery = SqlServerChangeTrackingMergeQuery.empty

  override val completedWatermarkValue: Option[String] = Some(watermarkValue)

object SqlServerChangeTrackingWatermarkOnlyBatch:
  def apply(targetName: String, watermarkValue: String): SqlServerChangeTrackingWatermarkOnlyBatch =
    new SqlServerChangeTrackingWatermarkOnlyBatch(targetName, watermarkValue)
