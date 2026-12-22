package com.sneaksanddata.arcane.framework
package utils

import exceptions.FatalStreamFailException

import scala.util.matching.Regex

/** Minimal, source-agnostic renderer for custom merge-query templates (see `docs/delete_insert.md`).
  *
  * Supports exactly two constructs, both delimited by double curly braces:
  *   - simple variable substitution: `{{name}}`, looked up in the `variables` map.
  *   - a list-expansion/for-loop construct: `{{"<literal with $var interpolation>" for var in list_name}}`, which
  *     substitutes `$var` inside the quoted literal for every element of `lists(list_name)`, joining all expansions
  *     with `, `.
  *
  * This is intentionally not a general expression language: any other tag shape is treated as a malformed template.
  */
object QueryTemplateRenderer:

  // matches a single {{ ... }} tag, capturing its trimmed inner content
  private val tagPattern: Regex = """\{\{\s*(.*?)\s*\}\}""".r

  // matches the for-loop construct: "<literal>" for <var> in <list>
  private val forLoopPattern: Regex = """^"([^"]*)"\s+for\s+(\w+)\s+in\s+(\w+)$""".r

  // matches a bare variable reference
  private val variablePattern: Regex = """^(\w+)$""".r

  /** Renders a template by substituting `{{var}}` references and expanding `{{"..." for var in list}}` constructs.
    *
    * @param template
    *   the raw template text.
    * @param variables
    *   scalar variables available for `{{name}}` substitution (e.g. `sink`, `batch`, `sink_alias`).
    * @param lists
    *   named lists available for the for-loop construct (e.g. `sink_fields`).
    * @return
    *   the rendered template text.
    * @throws FatalStreamFailException
    *   if the template references an unknown variable/list, or contains a malformed `{{...}}` expression.
    */
  def render(template: String, variables: Map[String, String], lists: Map[String, Seq[String]]): String =
    tagPattern.replaceAllIn(template, m => Regex.quoteReplacement(renderTag(m.group(1), variables, lists)))

  private def renderTag(tag: String, variables: Map[String, String], lists: Map[String, Seq[String]]): String =
    tag match
      case forLoopPattern(literal, loopVariable, listName) =>
        renderForLoop(literal, loopVariable, listName, lists)
      case variablePattern(name) =>
        variables.getOrElse(
          name,
          throw FatalStreamFailException(
            s"Unknown query template variable '$name'. Known variables: ${variables.keys.toSeq.sorted.mkString(", ")}"
          )
        )
      case malformed =>
        throw FatalStreamFailException(s"Malformed query template expression: '{{$malformed}}'")

  private def renderForLoop(
      literal: String,
      loopVariable: String,
      listName: String,
      lists: Map[String, Seq[String]]
  ): String =
    val values = lists.getOrElse(
      listName,
      throw FatalStreamFailException(
        s"Unknown query template list '$listName'. Known lists: ${lists.keys.toSeq.sorted.mkString(", ")}"
      )
    )
    values.map(value => literal.replace(s"$$$loopVariable", value)).mkString(", ")
