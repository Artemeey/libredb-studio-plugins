/**
 * The statement's figures as the results panel shows them. The provider owns the labels, order and formatting; the
 * first three (rows read, bytes read, memory usage) are read inline, the rest only on hover. Elapsed time is already
 * the answer's `executionTimeMs`. A counter the server did not report is left out.
 */
import type { QueryStat } from "@libredb/provider-sdk/calls";
import { formatBytes } from "@libredb/provider-sdk/values";
import type { ClickHouseStatementStats } from "./transport";

/** A count as text with its thousands separated, the way the results panel writes numbers. */
function count(value: number): string {
  return value.toLocaleString("en-US");
}

/** The figures of one statement, in the order the results panel shows them: empty where the server reported none. */
export function statementStats(stats: ClickHouseStatementStats): QueryStat[] {
  const items: QueryStat[] = [];
  if (stats.readRows !== undefined) {
    items.push({ key: "rowsRead", label: "Rows read", value: stats.readRows, unit: "rows" });
  }
  if (stats.readBytes !== undefined) {
    items.push({ key: "bytesRead", label: "Bytes read", value: formatBytes(stats.readBytes) });
  }
  if (stats.memoryUsageBytes !== undefined) {
    items.push({ key: "memoryUsage", label: "Memory usage", value: formatBytes(stats.memoryUsageBytes) });
  }
  if (stats.resultRows !== undefined) {
    items.push({ key: "resultRows", label: "Result rows", value: stats.resultRows, unit: "rows" });
  }
  if (stats.resultBytes !== undefined) {
    items.push({ key: "resultBytes", label: "Result bytes", value: formatBytes(stats.resultBytes) });
  }
  if (stats.writtenRows !== undefined) {
    items.push({ key: "writtenRows", label: "Written rows", value: stats.writtenRows, unit: "rows" });
  }
  if (stats.writtenBytes !== undefined) {
    items.push({ key: "writtenBytes", label: "Written bytes", value: formatBytes(stats.writtenBytes) });
  }
  if (stats.totalRowsToRead !== undefined) {
    items.push({
      key: "totalRowsToRead",
      label: "Rows to read",
      value: stats.totalRowsToRead,
      unit: "rows",
      hint: "The rows the server expects the statement to read",
    });
  }
  if (stats.rowsBeforeLimitAtLeast !== undefined) {
    items.push({
      key: "rowsBeforeLimit",
      label: "Rows before limit",
      value: stats.rowsBeforeLimitAtLeast,
      hint: `At least ${count(stats.rowsBeforeLimitAtLeast)} rows were counted before the LIMIT cut the result (an estimate)`,
    });
  }
  return items;
}
