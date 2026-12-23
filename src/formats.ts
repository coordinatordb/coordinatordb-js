/** All 23 built-in CoordinatorDB data formats. */
export const Format = {
  ArrowFile: "arrow_file",
  ArrowStream: "arrow_stream",
  BinaryColumnBlocks: "binary_column_blocks",
  BinaryRows: "binary_rows",
  BinaryRowsWithNames: "binary_rows_with_column_names",
  BinaryRowsWithNamesAndTypes: "binary_rows_with_column_names_and_types",
  Chart: "chart",
  CSV: "csv",
  CSVWithNames: "csv_with_column_names",
  CSVWithNamesAndTypes: "csv_with_column_names_and_types",
  JSONLines: "json_lines",
  MessagePack: "message_pack",
  NumPy: "numpy",
  OneFieldPerLine: "one_field_per_line",
  Parquet: "parquet",
  Protobuf: "protobuf",
  Regexp: "regexp",
  SQLValues: "sql_values",
  Table: "table",
  TSV: "tsv",
  TSVWithNames: "tsv_with_column_names",
  TSVWithNamesAndTypes: "tsv_with_column_names_and_types",
  XLSX: "xlsx",
} as const;

export type FormatName = (typeof Format)[keyof typeof Format];

/** All built-in CoordinatorDB formats in canonical bytewise name order. */
export const ALL_FORMATS: readonly FormatName[] = [
  Format.ArrowFile,
  Format.ArrowStream,
  Format.BinaryColumnBlocks,
  Format.BinaryRows,
  Format.BinaryRowsWithNames,
  Format.BinaryRowsWithNamesAndTypes,
  Format.Chart,
  Format.CSV,
  Format.CSVWithNames,
  Format.CSVWithNamesAndTypes,
  Format.JSONLines,
  Format.MessagePack,
  Format.NumPy,
  Format.OneFieldPerLine,
  Format.Parquet,
  Format.Protobuf,
  Format.Regexp,
  Format.SQLValues,
  Format.Table,
  Format.TSV,
  Format.TSVWithNames,
  Format.TSVWithNamesAndTypes,
  Format.XLSX,
];

const INPUT_FORMATS: ReadonlySet<string> = new Set([
  Format.ArrowFile,
  Format.ArrowStream,
  Format.BinaryColumnBlocks,
  Format.BinaryRows,
  Format.BinaryRowsWithNames,
  Format.BinaryRowsWithNamesAndTypes,
  Format.CSV,
  Format.CSVWithNames,
  Format.CSVWithNamesAndTypes,
  Format.JSONLines,
  Format.MessagePack,
  Format.NumPy,
  Format.Parquet,
  Format.Protobuf,
  Format.Regexp,
  Format.SQLValues,
  Format.TSV,
  Format.TSVWithNames,
  Format.TSVWithNamesAndTypes,
  Format.XLSX,
]);

const OUTPUT_FORMATS: ReadonlySet<string> = new Set([
  Format.ArrowFile,
  Format.ArrowStream,
  Format.BinaryColumnBlocks,
  Format.BinaryRowsWithNames,
  Format.BinaryRowsWithNamesAndTypes,
  Format.Chart,
  Format.CSV,
  Format.CSVWithNames,
  Format.CSVWithNamesAndTypes,
  Format.JSONLines,
  Format.MessagePack,
  Format.NumPy,
  Format.OneFieldPerLine,
  Format.Parquet,
  Format.Protobuf,
  Format.Table,
  Format.TSV,
  Format.TSVWithNames,
  Format.TSVWithNamesAndTypes,
  Format.XLSX,
]);

/** Reports whether CoordinatorDB accepts this format for INSERT / file input. */
export function isInputFormat(format: string): boolean {
  return INPUT_FORMATS.has(format);
}

/** Reports whether CoordinatorDB can render query results in this format. */
export function isOutputFormat(format: string): boolean {
  return OUTPUT_FORMATS.has(format);
}
