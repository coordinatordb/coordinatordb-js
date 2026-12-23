/** Broad error class determined by the thousands digit of an engine error code. */
export type ErrorCategory =
  | "unknown"
  | "sql"
  | "format"
  | "io"
  | "constraint"
  | "server"
  | "resource_limit";

/** Canonical v2 server error subtype classification (CLIENT_CONTRACT.md §9.5). */
export type ServerErrorSubtype =
  | "authentication"
  | "permission"
  | "transaction_conflict"
  | "constraint_violation"
  | "rate_limit"
  | "cluster_failover"
  | "sql"
  | "coordinator";

/** Complete error subtype taxonomy across server, transport, and client errors. */
export type ErrorSubtype = ServerErrorSubtype | "connection" | "client";

/** Complete registry of all 147 stable CoordinatorDB engine error codes. */
export const ErrorCode = {
  SQLError: 1000,
  SyntaxError: 1001,
  UnknownTable: 1002,
  UnknownColumn: 1003,
  UnknownDatabase: 1004,
  UnknownIndex: 1005,
  UnknownView: 1006,
  UnknownFunction: 1008,
  ObjectAlreadyExists: 1010,
  AmbiguousColumn: 1011,
  InvalidArgument: 1012,
  UnsupportedFeature: 1013,
  InvalidTransactionState: 1014,
  ReadOnly: 1017,
  TypeMismatch: 1018,
  StringTooLong: 1021,
  IncorrectData: 1025,
  IncompleteInput: 1026,
  ColumnCountMismatch: 1027,
  WrongArgumentCount: 1028,
  FunctionMisuse: 1029,
  UnknownWindow: 1030,
  CircularReference: 1031,
  SQLLimitExceeded: 1032,
  InvalidDefinition: 1033,
  DependentObjectsExist: 1035,
  DuplicateColumn: 1036,
  UnknownType: 1037,
  InvalidTypeDefinition: 1038,
  DataTypeCannotBeUsedInTables: 1039,
  IllegalTypeOfArgument: 1040,
  NoCommonType: 1041,
  CannotConvertType: 1042,
  CannotParseText: 1043,
  UnknownElementOfEnum: 1044,
  DecimalOverflow: 1045,
  TooLargeStringSize: 1046,
  IllegalDivision: 1047,
  UnknownTimezone: 1048,
  SizesOfArraysDontMatch: 1049,
  SuspiciousTypeForLowCardinality: 1050,
  IncorrectResultOfScalarSubquery: 1051,
  CannotParseNumber: 1052,
  CannotParseBool: 1053,
  CannotParseDate: 1054,
  CannotParseDatetime: 1055,
  CannotParseUUID: 1056,
  CannotParseIPv4: 1057,
  CannotParseIPv6: 1058,
  CannotReadArrayFromText: 1059,
  CannotReadMapFromText: 1060,
  CannotParseInputAssertionFailed: 1061,
  CannotParseQuotedString: 1062,
  UnexpectedDataAfterParsedValue: 1063,
  ArgumentOutOfBound: 1064,
  AttemptToReadAfterEOF: 1065,
  UnsupportedCollationLocale: 1066,
  BadCollation: 1067,
  ExpectedAllOrDistinct: 1068,
  TooDeepRecursion: 1069,
  InvalidLimitExpression: 1070,
  UnknownStorage: 1071,
  UnknownIndexType: 1072,
  UnknownSetting: 1073,
  InvalidSettingValue: 1074,
  InvalidEngineArguments: 1075,
  TextIndexNotSupportedByEngine: 1078,
  UpdateDeleteNotSupportedByEngine: 1079,
  SortingKeyNotSupportedByEngine: 1085,
  ColumnTypeNotSupportedByEngine: 1086,
  SortingKeyElementNotAStoredColumn: 1088,
  DuplicateSortingKeyColumn: 1089,
  PrimaryKeyNotPrefixOfSortingKey: 1090,
  TooManyParts: 1091,
  AlterSettingsNotSupportedByEngine: 1092,
  ReadonlySetting: 1093,
  SettingConstraintViolation: 1094,
  MergesStopped: 1095,
  AlterOfColumnIsForbidden: 1096,
  CannotUpdateColumn: 1097,
  Unfinished: 1098,
  MultipleAssignmentsToColumn: 1099,
  NotFoundColumnInBlock: 1100,
  NotAnAggregate: 1101,
  FunctionThrowIfValueIsNonZero: 1102,
  TooLargeArraySize: 1103,
  CannotExtractTableStructure: 1104,
  ClusterDoesntExist: 1105,
  AccessDenied: 1106,
  UnknownDictionary: 1107,
  ConcurrentDDL: 1108,
  UnknownProjection: 1109,
  TransactionConflict: 1110,
  UnknownSavepoint: 1111,
  UnknownQueryParameter: 1112,
  InvalidParameterCount: 1113,
  PreparedStatementAlreadyExists: 1114,
  UnknownPreparedStatement: 1115,
  GeneratedAlwaysColumn: 1116,
  SequenceExhausted: 1117,
  TooManyGroupingSets: 1118,
  ConflictTargetRequired: 1119,
  MaterializedViewCycle: 1120,
  TriggerRecursionLimit: 1121,
  ProcedureRecursionLimit: 1122,
  ProcedureException: 1123,
  NoDataFound: 1124,
  TooManyRows: 1125,
  TooManyPartitions: 1126,
  PartitioningNotSupportedByEngine: 1127,
  UnknownPartition: 1128,
  UnknownNode: 1129,
  NodeAlreadyExists: 1130,
  FormatError: 2000,
  ChecksumDoesntMatch: 2001,
  CannotDecompress: 2002,
  TooManyUnexpectedDataParts: 2003,
  IOError: 3000,
  DatabaseInUse: 3002,
  ObjectStorageError: 3003,
  ObjectStorageReadOnly: 3004,
  UnknownStorageConnection: 3005,
  ConstraintViolation: 4000,
  CheckViolation: 4004,
  UniqueViolation: 4005,
  ForeignKeyViolation: 4006,
  UnknownError: 5000,
  ProtocolError: 5001,
  ConfigurationError: 5002,
  ResponseTooLarge: 5003,
  InternalError: 5004,
  RequestTooLarge: 5006,
  AuthenticationRequired: 5007,
  AuthenticationFailed: 5008,
  NoMetastoreQuorum: 5009,
  NotMetastoreLeader: 5010,
  ShardFailoverInProgress: 5011,
  DistributedTxOutcomeUnknown: 5012,
  QueryMemoryLimitExceeded: 6001,
  ServerMemoryLimitExceeded: 6002,
  TooManyQueries: 6003,
  TooManyConnections: 6004,
  TimeoutExceeded: 6005,
  TooManyRetriesToFetchParts: 6006,
  QueryWasCancelled: 6007,
  AsyncInsertQueueFull: 6008,
  AsyncInsertTimeout: 6009,
} as const;

export type ErrorCodeValue = (typeof ErrorCode)[keyof typeof ErrorCode] | (number & {});

const ERROR_CODE_NAMES: ReadonlyMap<number, string> = new Map<number, string>([
  [1000, "SQL_ERROR"],
  [1001, "SYNTAX_ERROR"],
  [1002, "UNKNOWN_TABLE"],
  [1003, "UNKNOWN_COLUMN"],
  [1004, "UNKNOWN_DATABASE"],
  [1005, "UNKNOWN_INDEX"],
  [1006, "UNKNOWN_VIEW"],
  [1008, "UNKNOWN_FUNCTION"],
  [1010, "OBJECT_ALREADY_EXISTS"],
  [1011, "AMBIGUOUS_COLUMN"],
  [1012, "INVALID_ARGUMENT"],
  [1013, "UNSUPPORTED_FEATURE"],
  [1014, "INVALID_TRANSACTION_STATE"],
  [1017, "READ_ONLY"],
  [1018, "TYPE_MISMATCH"],
  [1021, "STRING_TOO_LONG"],
  [1025, "INCORRECT_DATA"],
  [1026, "INCOMPLETE_INPUT"],
  [1027, "COLUMN_COUNT_MISMATCH"],
  [1028, "WRONG_ARGUMENT_COUNT"],
  [1029, "FUNCTION_MISUSE"],
  [1030, "UNKNOWN_WINDOW"],
  [1031, "CIRCULAR_REFERENCE"],
  [1032, "SQL_LIMIT_EXCEEDED"],
  [1033, "INVALID_DEFINITION"],
  [1035, "DEPENDENT_OBJECTS_EXIST"],
  [1036, "DUPLICATE_COLUMN"],
  [1037, "UNKNOWN_TYPE"],
  [1038, "INVALID_TYPE_DEFINITION"],
  [1039, "DATA_TYPE_CANNOT_BE_USED_IN_TABLES"],
  [1040, "ILLEGAL_TYPE_OF_ARGUMENT"],
  [1041, "NO_COMMON_TYPE"],
  [1042, "CANNOT_CONVERT_TYPE"],
  [1043, "CANNOT_PARSE_TEXT"],
  [1044, "UNKNOWN_ELEMENT_OF_ENUM"],
  [1045, "DECIMAL_OVERFLOW"],
  [1046, "TOO_LARGE_STRING_SIZE"],
  [1047, "ILLEGAL_DIVISION"],
  [1048, "UNKNOWN_TIMEZONE"],
  [1049, "SIZES_OF_ARRAYS_DONT_MATCH"],
  [1050, "SUSPICIOUS_TYPE_FOR_LOW_CARDINALITY"],
  [1051, "INCORRECT_RESULT_OF_SCALAR_SUBQUERY"],
  [1052, "CANNOT_PARSE_NUMBER"],
  [1053, "CANNOT_PARSE_BOOL"],
  [1054, "CANNOT_PARSE_DATE"],
  [1055, "CANNOT_PARSE_DATETIME"],
  [1056, "CANNOT_PARSE_UUID"],
  [1057, "CANNOT_PARSE_IPV4"],
  [1058, "CANNOT_PARSE_IPV6"],
  [1059, "CANNOT_READ_ARRAY_FROM_TEXT"],
  [1060, "CANNOT_READ_MAP_FROM_TEXT"],
  [1061, "CANNOT_PARSE_INPUT_ASSERTION_FAILED"],
  [1062, "CANNOT_PARSE_QUOTED_STRING"],
  [1063, "UNEXPECTED_DATA_AFTER_PARSED_VALUE"],
  [1064, "ARGUMENT_OUT_OF_BOUND"],
  [1065, "ATTEMPT_TO_READ_AFTER_EOF"],
  [1066, "UNSUPPORTED_COLLATION_LOCALE"],
  [1067, "BAD_COLLATION"],
  [1068, "EXPECTED_ALL_OR_DISTINCT"],
  [1069, "TOO_DEEP_RECURSION"],
  [1070, "INVALID_LIMIT_EXPRESSION"],
  [1071, "UNKNOWN_STORAGE"],
  [1072, "UNKNOWN_INDEX_TYPE"],
  [1073, "UNKNOWN_SETTING"],
  [1074, "INVALID_SETTING_VALUE"],
  [1075, "INVALID_ENGINE_ARGUMENTS"],
  [1078, "TEXT_INDEX_NOT_SUPPORTED_BY_ENGINE"],
  [1079, "UPDATE_DELETE_NOT_SUPPORTED_BY_ENGINE"],
  [1085, "SORTING_KEY_NOT_SUPPORTED_BY_ENGINE"],
  [1086, "COLUMN_TYPE_NOT_SUPPORTED_BY_ENGINE"],
  [1088, "SORTING_KEY_ELEMENT_NOT_A_STORED_COLUMN"],
  [1089, "DUPLICATE_SORTING_KEY_COLUMN"],
  [1090, "PRIMARY_KEY_NOT_PREFIX_OF_SORTING_KEY"],
  [1091, "TOO_MANY_PARTS"],
  [1092, "ALTER_SETTINGS_NOT_SUPPORTED_BY_ENGINE"],
  [1093, "READONLY_SETTING"],
  [1094, "SETTING_CONSTRAINT_VIOLATION"],
  [1095, "MERGES_STOPPED"],
  [1096, "ALTER_OF_COLUMN_IS_FORBIDDEN"],
  [1097, "CANNOT_UPDATE_COLUMN"],
  [1098, "UNFINISHED"],
  [1099, "MULTIPLE_ASSIGNMENTS_TO_COLUMN"],
  [1100, "NOT_FOUND_COLUMN_IN_BLOCK"],
  [1101, "NOT_AN_AGGREGATE"],
  [1102, "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO"],
  [1103, "TOO_LARGE_ARRAY_SIZE"],
  [1104, "CANNOT_EXTRACT_TABLE_STRUCTURE"],
  [1105, "CLUSTER_DOESNT_EXIST"],
  [1106, "ACCESS_DENIED"],
  [1107, "UNKNOWN_DICTIONARY"],
  [1108, "CONCURRENT_DDL"],
  [1109, "UNKNOWN_PROJECTION"],
  [1110, "TRANSACTION_CONFLICT"],
  [1111, "UNKNOWN_SAVEPOINT"],
  [1112, "UNKNOWN_QUERY_PARAMETER"],
  [1113, "INVALID_PARAMETER_COUNT"],
  [1114, "PREPARED_STATEMENT_ALREADY_EXISTS"],
  [1115, "UNKNOWN_PREPARED_STATEMENT"],
  [1116, "GENERATED_ALWAYS_COLUMN"],
  [1117, "SEQUENCE_EXHAUSTED"],
  [1118, "TOO_MANY_GROUPING_SETS"],
  [1119, "CONFLICT_TARGET_REQUIRED"],
  [1120, "MATERIALIZED_VIEW_CYCLE"],
  [1121, "TRIGGER_RECURSION_LIMIT"],
  [1122, "PROCEDURE_RECURSION_LIMIT"],
  [1123, "PROCEDURE_EXCEPTION"],
  [1124, "NO_DATA_FOUND"],
  [1125, "TOO_MANY_ROWS"],
  [1126, "TOO_MANY_PARTITIONS"],
  [1127, "PARTITIONING_NOT_SUPPORTED_BY_ENGINE"],
  [1128, "UNKNOWN_PARTITION"],
  [1129, "UNKNOWN_NODE"],
  [1130, "NODE_ALREADY_EXISTS"],
  [2000, "FORMAT_ERROR"],
  [2001, "CHECKSUM_DOESNT_MATCH"],
  [2002, "CANNOT_DECOMPRESS"],
  [2003, "TOO_MANY_UNEXPECTED_DATA_PARTS"],
  [3000, "IO_ERROR"],
  [3002, "DATABASE_IN_USE"],
  [3003, "OBJECT_STORAGE_ERROR"],
  [3004, "OBJECT_STORAGE_READ_ONLY"],
  [3005, "UNKNOWN_STORAGE_CONNECTION"],
  [4000, "CONSTRAINT_VIOLATION"],
  [4004, "CHECK_VIOLATION"],
  [4005, "UNIQUE_VIOLATION"],
  [4006, "FOREIGN_KEY_VIOLATION"],
  [5000, "UNKNOWN_ERROR"],
  [5001, "PROTOCOL_ERROR"],
  [5002, "CONFIGURATION_ERROR"],
  [5003, "RESPONSE_TOO_LARGE"],
  [5004, "INTERNAL_ERROR"],
  [5006, "REQUEST_TOO_LARGE"],
  [5007, "AUTHENTICATION_REQUIRED"],
  [5008, "AUTHENTICATION_FAILED"],
  [5009, "NO_METASTORE_QUORUM"],
  [5010, "NOT_METASTORE_LEADER"],
  [5011, "SHARD_FAILOVER_IN_PROGRESS"],
  [5012, "DISTRIBUTED_TX_OUTCOME_UNKNOWN"],
  [6001, "QUERY_MEMORY_LIMIT_EXCEEDED"],
  [6002, "SERVER_MEMORY_LIMIT_EXCEEDED"],
  [6003, "TOO_MANY_QUERIES"],
  [6004, "TOO_MANY_CONNECTIONS"],
  [6005, "TIMEOUT_EXCEEDED"],
  [6006, "TOO_MANY_RETRIES_TO_FETCH_PARTS"],
  [6007, "QUERY_WAS_CANCELLED"],
  [6008, "ASYNC_INSERT_QUEUE_FULL"],
  [6009, "ASYNC_INSERT_TIMEOUT"],
]);

const RETRYABLE_ERROR_CODES: ReadonlySet<number> = new Set<number>([
  ErrorCode.TooManyParts,
  ErrorCode.ConcurrentDDL,
  ErrorCode.TransactionConflict,
  ErrorCode.NoMetastoreQuorum,
  ErrorCode.NotMetastoreLeader,
  ErrorCode.ShardFailoverInProgress,
  ErrorCode.TooManyQueries,
  ErrorCode.TooManyConnections,
  ErrorCode.TimeoutExceeded,
]);

/** Returns the symbolic uppercase CoordinatorDB error name (e.g. "UNKNOWN_TABLE") or "". */
export function errorCodeName(code: number): string {
  return ERROR_CODE_NAMES.get(code) ?? "";
}

/** Returns the broad ErrorCategory for a CoordinatorDB numeric error code. */
export function errorCodeCategory(code: number): ErrorCategory {
  switch (Math.floor(code / 1000)) {
    case 1:
      return "sql";
    case 2:
      return "format";
    case 3:
      return "io";
    case 4:
      return "constraint";
    case 5:
      return "server";
    case 6:
      return "resource_limit";
    default:
      return "unknown";
  }
}

/**
 * Deterministically classifies a CoordinatorDB server error into its v2 subtype
 * following the exact 8-tier top-to-bottom precedence in CLIENT_CONTRACT.md §9.5.
 */
export function classifyServerError(code: number, httpStatus: number): ServerErrorSubtype {
  // 1. authentication
  if (
    code === ErrorCode.AuthenticationRequired ||
    code === ErrorCode.AuthenticationFailed ||
    httpStatus === 401
  ) {
    return "authentication";
  }
  // 2. permission
  if (code === ErrorCode.ReadOnly || code === ErrorCode.AccessDenied || httpStatus === 403) {
    return "permission";
  }
  // 3. transaction_conflict
  if (code === ErrorCode.TransactionConflict || httpStatus === 409) {
    return "transaction_conflict";
  }
  // 4. constraint_violation
  if (code >= 4000 && code <= 4999) {
    return "constraint_violation";
  }
  // 5. rate_limit
  if (
    code === ErrorCode.TooManyParts ||
    (code >= 6000 && code <= 6999) ||
    httpStatus === 503 ||
    httpStatus === 504
  ) {
    return "rate_limit";
  }
  // 6. cluster_failover
  if (
    code === ErrorCode.NoMetastoreQuorum ||
    code === ErrorCode.NotMetastoreLeader ||
    code === ErrorCode.ShardFailoverInProgress
  ) {
    return "cluster_failover";
  }
  // 7. sql
  if (code >= 1000 && code <= 1999) {
    return "sql";
  }
  // 8. coordinator (catch-all)
  return "coordinator";
}

/** Kind of client-side sentinel error thrown by @coordinatordb/client. */
export type ClientErrorKind =
  | "NO_ROWS"
  | "TOO_MANY_ROWS"
  | "CLOSED"
  | "INVALID_CONFIG"
  | "SESSION_BUSY";

/** Client-side error (configuration, lifecycle, cursor strictness, or active session stream). */
export class ClientError extends Error {
  readonly kind: ClientErrorKind;
  readonly subtype = "client" as const;

  constructor(kind: ClientErrorKind, message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "ClientError";
    this.kind = kind;
    Object.setPrototypeOf(this, new.target.prototype);
  }
}

/** Alias for ClientError. */
export const CoordinatorClientError = ClientError;
export type CoordinatorClientError = ClientError;

export function createNoRowsError(): ClientError {
  return new ClientError("NO_ROWS", "coordinatordb: no rows in result set");
}

export function createTooManyRowsError(): ClientError {
  return new ClientError("TOO_MANY_ROWS", "coordinatordb: query returned more than one row");
}

export function createClosedError(resource = "resource"): ClientError {
  return new ClientError("CLOSED", `coordinatordb: ${resource} is closed`);
}

export function createInvalidConfigError(detail: string): ClientError {
  return new ClientError("INVALID_CONFIG", `coordinatordb: invalid configuration: ${detail}`);
}

export function createSessionBusyError(): ClientError {
  return new ClientError(
    "SESSION_BUSY",
    "coordinatordb: session has an open streaming query; close QueryResult before executing another statement"
  );
}

export interface ConnectionErrorOptions {
  dialFailed?: boolean;
  timedOut?: boolean;
  endpoint?: string;
  cause?: unknown;
}

/** Transport, DNS, TCP/TLS dial, socket timeout, or mid-stream EOF error. */
export class ConnectionError extends Error {
  readonly dialFailed: boolean;
  readonly timedOut: boolean;
  readonly endpoint?: string;
  readonly subtype = "connection" as const;

  constructor(message: string, options: ConnectionErrorOptions = {}) {
    super(message, options.cause !== undefined ? { cause: options.cause } : undefined);
    this.name = "ConnectionError";
    this.dialFailed = Boolean(options.dialFailed);
    this.timedOut = Boolean(options.timedOut);
    this.endpoint = options.endpoint;
    Object.setPrototypeOf(this, new.target.prototype);
  }
}

export interface CoordinatorErrorInit {
  code?: number;
  errorName?: string;
  message: string;
  raw?: string;
  httpStatus?: number;
  inTransaction?: boolean;
  cause?: unknown;
}

/** Structured error returned by a CoordinatorDB server. */
export class CoordinatorError extends Error {
  /** Stable CoordinatorDB numeric error code (0 if not parsed). */
  readonly code: number;

  /** Symbolic uppercase CoordinatorDB error name (e.g. "UNKNOWN_TABLE"). */
  readonly errorName: string;

  /** Human-readable server message (without the exception prefix). */
  readonly serverMessage: string;

  /** Full unparsed server response body. */
  readonly raw: string;

  /** HTTP response status code (0 for non-HTTP transports). */
  readonly httpStatus: number;

  /** Server's X-CoordinatorDB-In-Transaction header value on session responses. */
  readonly inTransaction?: boolean;

  /** Canonical v2 server error subtype. */
  readonly subtype: ServerErrorSubtype;

  constructor(init: CoordinatorErrorInit, subtypeOverride?: ServerErrorSubtype) {
    const code = init.code ?? 0;
    const errorName = init.errorName ?? "";
    const httpStatus = init.httpStatus ?? 0;
    const msg = init.message;
    let formatted: string;
    if (code !== 0 && errorName !== "") {
      formatted = `coordinatordb: [${code} ${errorName}] ${msg}`;
    } else if (httpStatus !== 0) {
      formatted = msg ? `coordinatordb: HTTP ${httpStatus}: ${msg}` : `coordinatordb: HTTP ${httpStatus}`;
    } else {
      formatted = msg ? `coordinatordb: ${msg}` : "coordinatordb: unknown error";
    }
    super(formatted, init.cause !== undefined ? { cause: init.cause } : undefined);
    this.name = "CoordinatorError";
    this.code = code;
    this.errorName = errorName;
    this.serverMessage = msg;
    this.raw = init.raw ?? msg;
    this.httpStatus = httpStatus;
    this.inTransaction = init.inTransaction;
    this.subtype = subtypeOverride ?? classifyServerError(code, httpStatus);
    Object.setPrototypeOf(this, new.target.prototype);
  }

  /** Broad error category derived from the numeric code. */
  get category(): ErrorCategory {
    return errorCodeCategory(this.code);
  }

  /** Reports whether this error matches the given CoordinatorDB numeric ErrorCode. */
  hasCode(code: number): boolean {
    return this.code === code;
  }

  /** Reports whether this error is transient and typically safe to retry. */
  isRetryable(): boolean {
    if (RETRYABLE_ERROR_CODES.has(this.code)) {
      return true;
    }
    return this.httpStatus === 503 || this.httpStatus === 504 || this.httpStatus === 409;
  }
}

/** Authentication failure (5007 AUTHENTICATION_REQUIRED, 5008 AUTHENTICATION_FAILED, HTTP 401). */
export class AuthenticationError extends CoordinatorError {
  constructor(init: CoordinatorErrorInit) {
    super(init, "authentication");
    this.name = "AuthenticationError";
  }
}

/** Permission or read-only denial (1017 READ_ONLY, 1106 ACCESS_DENIED, HTTP 403). */
export class PermissionError extends CoordinatorError {
  constructor(init: CoordinatorErrorInit) {
    super(init, "permission");
    this.name = "PermissionError";
  }
}

/** MVCC transaction write conflict (1110 TRANSACTION_CONFLICT, HTTP 409). */
export class TransactionConflictError extends CoordinatorError {
  constructor(init: CoordinatorErrorInit) {
    super(init, "transaction_conflict");
    this.name = "TransactionConflictError";
  }
}

/** Integrity constraint violation (4000..4999: CHECK, UNIQUE, FOREIGN KEY). */
export class ConstraintViolationError extends CoordinatorError {
  constructor(init: CoordinatorErrorInit) {
    super(init, "constraint_violation");
    this.name = "ConstraintViolationError";
  }
}

/** Rate limit, concurrency limit, or timeout error (1091, 6000..6999, HTTP 503/504). */
export class RateLimitError extends CoordinatorError {
  constructor(init: CoordinatorErrorInit) {
    super(init, "rate_limit");
    this.name = "RateLimitError";
  }
}

/** Cluster metastore/shard failover error (5009, 5010, 5011). */
export class ClusterFailoverError extends CoordinatorError {
  constructor(init: CoordinatorErrorInit) {
    super(init, "cluster_failover");
    this.name = "ClusterFailoverError";
  }
}

/** SQL syntax, schema, type, or semantic error (remaining 1000..1999). */
export class SqlError extends CoordinatorError {
  constructor(init: CoordinatorErrorInit) {
    super(init, "sql");
    this.name = "SqlError";
  }
}

/** Reports whether err is a CoordinatorError with the given numeric ErrorCode. */
export function isErrorCode(err: unknown, code: number): err is CoordinatorError {
  return err instanceof CoordinatorError && err.code === code;
}

/** Reports whether err is a ClientError with the given kind. */
export function isClientError(err: unknown, kind: ClientErrorKind): err is ClientError {
  return err instanceof ClientError && err.kind === kind;
}

const ENGINE_ERROR_PATTERN = /CoordinatorDB::Exception\s+\[code=(\d+)\s+name=([A-Z0-9_]+)\]:\s*([\s\S]*)/;

/**
 * Parses a CoordinatorDB HTTP error response body into the exact typed
 * CoordinatorError subclass matching CLIENT_CONTRACT.md §9.5.
 */
export function parseServerError(
  statusCode: number,
  body: string,
  inTransaction?: boolean
): CoordinatorError {
  const trimmed = body.trim();
  const match = ENGINE_ERROR_PATTERN.exec(trimmed);
  let init: CoordinatorErrorInit;
  if (match) {
    const parsedCode = Number.parseInt(match[1], 10);
    const code = Number.isNaN(parsedCode) ? 0 : parsedCode;
    const errorName = match[2];
    const message = match[3].trim() || `HTTP status ${statusCode}`;
    init = {
      code,
      errorName,
      message,
      raw: trimmed,
      httpStatus: statusCode,
      inTransaction,
    };
  } else {
    init = {
      code: 0,
      errorName: "",
      message: trimmed || `HTTP status ${statusCode}`,
      raw: trimmed,
      httpStatus: statusCode,
      inTransaction,
    };
  }

  switch (classifyServerError(init.code ?? 0, statusCode)) {
    case "authentication":
      return new AuthenticationError(init);
    case "permission":
      return new PermissionError(init);
    case "transaction_conflict":
      return new TransactionConflictError(init);
    case "constraint_violation":
      return new ConstraintViolationError(init);
    case "rate_limit":
      return new RateLimitError(init);
    case "cluster_failover":
      return new ClusterFailoverError(init);
    case "sql":
      return new SqlError(init);
    case "coordinator":
      return new CoordinatorError(init, "coordinator");
  }
}
