#' Open a persistent connection to a database source
#'
#' Returns a DBI connection using the source's existing credential lookup and
#' driver setup. Supports CORA, ICCA, and the Softalmo ophthalmology database.
#'
#' @param source Database source. Use `"cora"`, `"icca"`, or `"softalmo"`.
#' @param ... Named options forwarded to the source's connection factory.
#'   CORA accepts `ojdbc_jar` and `ks_path`. ICCA accepts `instance`
#'   (`"adult"`, the default, or `"ped"`), `driver`, `database`, and `tds_version`.
#'   When `driver` is omitted, ICCA selects the first registered driver in this
#'   order, starting with `"FreeTDS"`, followed by `"ODBC Driver 18 for SQL Server"`,
#'   `"ODBC Driver 17 for SQL Server"`, `"SQL Server Native Client 11.0"`,
#'   `"SQL Server"`. `tds_version` applies to FreeTDS connections.
#'   Softalmo accepts `driver` (default `"SQL Server"` on Windows and
#'   `"FreeTDS"` elsewhere), `database` (default `"Softalmo"`), `tds_version`
#'   (default `"7.4"` for FreeTDS), and `ks_path` (defaults to the active d2imr
#'   keystore).
#' @return A DBI connection owned by the caller. Close it with
#'   `DBI::dbDisconnect()` when finished, including when a query fails.
#' @details
#' Use this connection directly with DBI or dbplyr, or pass it as `connection`
#' to [cora_query()] or [icca_query()]. Those functions still open and close a
#' transient connection when called without `connection`.
#'
#' CORA uses DBI, RJDBC, rJava, and d2imr plus an Oracle JDBC driver. ICCA and
#' Softalmo use DBI, odbc, and d2imr plus a configured ODBC driver. The Softalmo
#' connector uses SQL Server connection settings with FreeTDS or a Microsoft
#' SQL Server ODBC driver. Its keystore entries are `db.softalmo.srv`,
#' `db.softalmo.port`, `db.softalmo.usr`, and `db.softalmo.pwd`.
#' @seealso [cora_query()], [icca_query()]
#' @examples
#' \dontrun{
#' con <- db_connect("cora")
#' tryCatch(
#'   DBI::dbGetQuery(con, "SELECT 1 AS n FROM dual"),
#'   finally = DBI::dbDisconnect(con)
#' )
#'
#' con <- db_connect("icca", instance = "ped")
#' tryCatch(
#'   icca_query("SELECT TOP 10 * FROM dbo.D_Encounter", connection = con),
#'   finally = DBI::dbDisconnect(con)
#' )
#' }
#' @export
db_connect <- function(source, ...) {
  if (!is.character(source) || length(source) != 1L || is.na(source) ||
      !source %in% c("cora", "icca", "softalmo")) {
    stop(
      "`source` must be one of \"cora\", \"icca\", or \"softalmo\" for a database connection.",
      call. = FALSE
    )
  }

  switch(source,
    cora = .cora_connect(...),
    icca = .icca_connect(...),
    softalmo = .softalmo_connect(...)
  )
}

.sql_server_odbc_connect <- function(driver, server, port, database, user,
                                     password, tds_version) {
  user <- .sql_server_odbc_credential(user)
  password <- .sql_server_odbc_credential(password)

  microsoft_driver <- grepl(
    "^(SQL Server( Native Client [0-9.]+)?|ODBC Driver [0-9]+ for SQL Server)$",
    driver, ignore.case = TRUE
  )
  if (microsoft_driver) {
    return(DBI::dbConnect(
      odbc::odbc(), driver = driver, server = paste0("tcp:", server, ",", port),
      database = database, uid = user, pwd = password
    ))
  }

  DBI::dbConnect(
    odbc::odbc(), driver = driver, server = server, Port = port,
    database = database, uid = user, pwd = password, TDS_Version = tds_version
  )
}

.sql_server_odbc_credential <- function(value) {
  # SQL Server treats single and double quote wrappers as credential characters.
  if (grepl("[{}=;]", value) || !identical(trimws(value), value)) {
    return(I(paste0("{", gsub("}", "}}", value, fixed = TRUE), "}")))
  }
  value
}
