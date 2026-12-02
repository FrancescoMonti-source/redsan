.softalmo_connect <- function(
    driver = if (.Platform$OS.type == "windows") "SQL Server" else "FreeTDS",
    database = "Softalmo", tds_version = "7.4", ks_path = NULL) {
  keys <- c(server = "db.softalmo.srv", port = "db.softalmo.port",
            user = "db.softalmo.usr", password = "db.softalmo.pwd")
  values <- .softalmo_keystore_values(keys, ks_path)
  values <- vapply(keys, function(key) {
    value <- as.character(values[[key]])
    if (length(value) != 1L || is.na(value) || !nzchar(trimws(value))) {
      stop("Required Softalmo key `", key, "` is missing or empty in the d2imr keystore.",
           call. = FALSE)
    }
    value
  }, character(1L))

  port_text <- trimws(values[["port"]])
  port <- suppressWarnings(as.integer(port_text))
  if (!grepl("^[0-9]+$", port_text) || is.na(port) || port < 1L || port > 65535L) {
    stop("Softalmo key `db.softalmo.port` must contain a valid TCP port.",
         call. = FALSE)
  }

  .softalmo_odbc_connect(driver, values[["server"]], port, database,
                         values[["user"]], values[["password"]], tds_version)
}

.softalmo_keystore_values <- function(keys, ks_path) {
  if (!requireNamespace("d2imr", quietly = TRUE)) {
    stop("Connecting to Softalmo requires the optional package `d2imr`.",
         call. = FALSE)
  }
  getter <- getExportedValue("d2imr", "d2im_keystore.get_all")
  if (is.null(ks_path)) getter(keys) else getter(keys, path = ks_path)
}

.softalmo_odbc_connect <- function(driver, server, port, database, user,
                                   password, tds_version) {
  for (package in c("DBI", "odbc")) {
    if (!requireNamespace(package, quietly = TRUE)) {
      stop("Connecting to Softalmo requires the optional package `", package, "`.",
           call. = FALSE)
    }
  }

  user <- .softalmo_odbc_credential(user)
  password <- .softalmo_odbc_credential(password)

  if (grepl("SQL Server", driver, ignore.case = TRUE)) {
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

.softalmo_odbc_credential <- function(value) {
  # SQL Server treats single and double quote wrappers as credential characters.
  if (grepl("[{}=;]", value) || !identical(trimws(value), value)) {
    return(I(paste0("{", gsub("}", "}}", value, fixed = TRUE), "}")))
  }
  value
}
