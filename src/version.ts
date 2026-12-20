/** Semantic version of the @coordinatordb/client library. */
export const VERSION = "0.1.0";

/** Default User-Agent header reported to CoordinatorDB's system.client_connections table. */
export function defaultClientName(): string {
  return `coordinatordb-js/${VERSION}`;
}
