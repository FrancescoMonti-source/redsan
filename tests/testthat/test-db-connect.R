test_that("db_connect returns the CORA connection and forwards options", {
  connection <- structure(list(), class = "fake_connection")
  seen <- NULL
  testthat::local_mocked_bindings(
    .cora_connect = function(...) {
      seen <<- list(...)
      connection
    },
    .icca_connect = function(...) stop("Unexpected ICCA connection"),
    .cora_disconnect = function(...) stop("Caller owns the connection"),
    .package = "redsan"
  )

  expect_identical(db_connect("cora"), connection)
  expect_identical(seen, list())

  expect_identical(
    db_connect("cora", ojdbc_jar = "/tmp/ojdbc.jar", ks_path = "/tmp/keystore"),
    connection
  )
  expect_identical(
    seen,
    list(ojdbc_jar = "/tmp/ojdbc.jar", ks_path = "/tmp/keystore")
  )
})

test_that("db_connect forwards ICCA instance and driver options", {
  connection <- structure(list(), class = "fake_connection")
  seen <- NULL
  testthat::local_mocked_bindings(
    .icca_connect = function(...) {
      seen <<- list(...)
      connection
    },
    .cora_connect = function(...) stop("Unexpected CORA connection"),
    .icca_disconnect = function(...) stop("Caller owns the connection"),
    .package = "redsan"
  )

  expect_identical(db_connect("icca"), connection)
  expect_identical(seen, list())
  for (instance in c("adult", "ped")) {
    expect_identical(db_connect("icca", instance = instance), connection)
    expect_identical(seen, list(instance = instance))
  }

  options <- list(instance = "ped", driver = "custom", database = "reporting",
                  tds_version = "7.3")
  expect_identical(do.call(db_connect, c(list(source = "icca"), options)), connection)
  expect_identical(seen, options)
})

test_that("db_connect uses the Softalmo keystore entries and returns the connection", {
  keys <- c("db.softalmo.srv", "db.softalmo.port", "db.softalmo.usr", "db.softalmo.pwd")
  values <- stats::setNames(list("server.example", "1433", "test-user", "test-password"), keys)
  connection <- structure(list(), class = "fake_connection")
  seen <- NULL
  testthat::local_mocked_bindings(
    .softalmo_keystore_values = function(keys, ks_path) {
      expect_identical(unname(keys), names(values))
      seen$ks_path <<- ks_path
      rev(values)
    },
    .softalmo_odbc_connect = function(driver, server, port, database, user,
                                      password, tds_version) {
      seen$options <<- list(driver, server, port, database, user, password, tds_version)
      connection
    },
    .package = "redsan"
  )

  expect_identical(db_connect("softalmo"), connection)
  expect_null(seen$ks_path)
  default_driver <- if (.Platform$OS.type == "windows") "SQL Server" else "FreeTDS"
  expect_identical(seen$options, list(
    default_driver, "server.example", 1433L, "Softalmo", "test-user", "test-password", "7.4"
  ))

  expect_identical(db_connect(
    "softalmo", driver = "custom", database = "reporting",
    tds_version = "7.3", ks_path = "/tmp/keystore"
  ), connection)
  expect_identical(seen$ks_path, "/tmp/keystore")
  expect_identical(seen$options, list(
    "custom", "server.example", 1433L, "reporting", "test-user", "test-password", "7.3"
  ))
})

test_that("db_connect rejects incomplete or invalid Softalmo configuration", {
  values <- list(db.softalmo.srv = "server.example", db.softalmo.port = "1433",
                 db.softalmo.usr = "test-user")
  testthat::local_mocked_bindings(
    .softalmo_keystore_values = function(...) values,
    .softalmo_odbc_connect = function(...) stop("Unexpected database connection"),
    .package = "redsan"
  )

  expect_error(db_connect("softalmo"), "db\\.softalmo\\.pwd.*missing or empty")
  values$db.softalmo.pwd <- "test-password"
  for (port in c("0", "65536", "1433.5", "invalid")) {
    values$db.softalmo.port <- port
    expect_error(db_connect("softalmo"), "db\\.softalmo\\.port.*valid TCP port")
  }
})

test_that("Softalmo sends SQL Server credentials without literal quote wrappers", {
  skip_if_not_installed("odbc")
  received <- NULL
  testthat::local_mocked_bindings(
    odbc_connect = function(connection_string, ...) {
      received <<- connection_string
      stop("Connection captured")
    },
    .package = "odbc"
  )
  connect <- function(password) {
    .softalmo_odbc_connect("SQL Server", "server.example", 1433L, NULL,
                           "example-user", password, "7.4")
  }

  expect_error(connect("example-password"), "Connection captured")
  expect_match(received, "(?:^|;)uid=example-user(?:;|$)", ignore.case = TRUE, perl = TRUE)
  expect_match(received, "(?:^|;)pwd=example-password(?:;|$)", ignore.case = TRUE, perl = TRUE)

  expect_error(connect("example;password"), "Connection captured")
  expect_match(tolower(received), "pwd={example;password}", fixed = TRUE)
})

test_that("db_connect rejects unsupported sources before connecting", {
  testthat::local_mocked_bindings(
    .cora_connect = function(...) stop("Unexpected database connection"),
    .icca_connect = function(...) stop("Unexpected database connection"),
    .package = "redsan"
  )

  for (source in list("edsan-ct", "unknown", "", "c", NULL, character(),
                      NA_character_, c("cora", "icca"), 1L, list("cora"))) {
    expect_error(db_connect(source), "source.*cora.*icca.*database")
  }
})

test_that("db_connect preserves source-specific errors", {
  testthat::local_mocked_bindings(
    .cora_connect = function(...) stop("CORA setup failed"),
    .icca_connect = function(instance = c("adult", "ped")) match.arg(instance),
    .package = "redsan"
  )

  expect_error(db_connect("cora"), "CORA setup failed")
  expect_error(db_connect("icca", instance = "unknown"), "arg")
  expect_error(db_connect("icca", unsupported = TRUE), "unused argument")
})
