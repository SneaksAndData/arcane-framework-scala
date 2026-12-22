package com.sneaksanddata.arcane.framework
package services.merging.query

import models.queries.{MergeQuery, OnSegment, WhenMatchedDelete, WhenMatchedUpdate, WhenNotMatchedInsert}

/** Shared shape for generating a `MergeQuery` for a staged batch.
  *
  * Captures the parts of the MERGE statement that are common to every batch type (`ON` clause keyed on a merge key
  * field, an optional `WHEN MATCHED ... DELETE`, a `WHEN MATCHED ... UPDATE` and a `WHEN NOT MATCHED ... INSERT`) while
  * leaving the exact predicates and columns to the implementation.
  */
trait MergeQueryGenerator:

  /** Builds a `MergeQuery` for a non-empty batch.
    * @param targetName
    *   Name of the table to merge data into
    * @param sourceQuery
    *   Query that produces the rows to merge from
    * @param partitionFields
    *   Extra columns (besides the merge key) that must match between the target and the source rows
    * @param columns
    *   Columns to update/insert
    */
  def apply(targetName: String, sourceQuery: String, partitionFields: Seq[String], columns: Seq[String]): MergeQuery

  /** Builds a placeholder `MergeQuery` for a watermark-only (empty) batch.
    */
  def empty: MergeQuery

/** Default implementation of `MergeQueryGenerator`, reproducing the exact `MergeQuery`/`MergeQuerySegment` composition
  * used by the `InsertUpdateDeleteSource`-backed batch types.
  *
  * @param mergeKeyField
  *   Name of the field used to match target and source rows in the `ON` clause
  * @param deleteSegment
  *   Optional `WHEN MATCHED ... DELETE` segment; `None` when the batch has no delete semantics
  * @param updateSegment
  *   Builds the `WHEN MATCHED ... UPDATE` segment from the columns to update
  * @param insertSegment
  *   Builds the `WHEN NOT MATCHED ... INSERT` segment from the columns to insert
  * @param isMergeKeyColumn
  *   Predicate used to exclude the merge key field from the partition/update columns
  */
final case class DefaultMergeQueryGenerator(
    mergeKeyField: String,
    deleteSegment: Option[WhenMatchedDelete],
    updateSegment: Seq[String] => WhenMatchedUpdate,
    insertSegment: Seq[String] => WhenNotMatchedInsert,
    isMergeKeyColumn: String => Boolean
) extends MergeQueryGenerator:

  def apply(targetName: String, sourceQuery: String, partitionFields: Seq[String], columns: Seq[String]): MergeQuery =
    val withOn = MergeQuery(targetName, sourceQuery)
      ++ OnSegment(Map.empty, mergeKeyField, partitionFields.filterNot(isMergeKeyColumn))
    val withDelete = deleteSegment.foldLeft(withOn)(_ ++ _)
    withDelete
      ++ updateSegment(columns.filterNot(isMergeKeyColumn))
      ++ insertSegment(columns)

  def empty: MergeQuery =
    MergeQuery("", "")
      ++ OnSegment(Map.empty, "", Seq.empty)
      ++ insertSegment(Seq.empty)
