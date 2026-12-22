package com.sneaksanddata.arcane.framework
package models.queries

/** A fully-rendered custom merge-query template (see `services.merging.query.CustomTemplateMergeQueryGenerator`).
  *
  * Unlike `MergeQuery`, the entire SQL text (including the `USING (...)` subquery and all `WHEN` clauses) is produced
  * up-front by `QueryTemplateRenderer` from the user-supplied template, so this is just a thin wrapper that lets a
  * rendered string flow through the `StreamingBatchQuery` contract.
  *
  * @param query
  *   the rendered SQL query text.
  */
case class RenderedQuery(query: String) extends StreamingBatchQuery
