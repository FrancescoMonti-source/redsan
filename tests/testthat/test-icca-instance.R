test_that("ICCA instance names map to the expected keystore prefixes", {
  expect_identical(redsan:::.icca_instance_prefix("adult"), "iccaadu")
  expect_identical(redsan:::.icca_instance_prefix("ped"), "iccaped")
  expect_error(redsan:::.icca_instance_prefix("other"), "arg")
})

test_that("public ICCA accessors expose adult and pediatric instance selection", {
  expect_true("instance" %in% names(formals(query_icca)))
  expect_true("instance" %in% names(formals(get_icca)))
  expect_true("instance" %in% names(formals(icca_catalog)))
  expect_true("instance" %in% names(formals(icca_describe)))
  expect_true("instance" %in% names(formals(icca_relations)))

  expect_identical(eval(formals(query_icca)$instance), c("adult", "ped"))
  expect_identical(eval(formals(get_icca)$instance), c("adult", "ped"))
  expect_identical(eval(formals(icca_catalog)$instance), c("adult", "ped"))
  expect_identical(eval(formals(icca_describe)$instance), c("adult", "ped"))
  expect_identical(eval(formals(icca_relations)$instance), c("adult", "ped"))
})

test_that("ICCA queries and catalog use a registered SQL Server ODBC driver", {
  skip_if_not_installed("DBI")
  skip_if_not_installed("odbc")

  drivers <- "SQL Server"
  calls <- list()
  connection <- structure(list(), class = "fake_connection")
  testthat::local_mocked_bindings(
    odbcListDrivers = function() data.frame(name = drivers),
    .package = "odbc"
  )
  testthat::local_mocked_bindings(
    dbConnect = function(drv, ...) {
      options <- list(...)
      names(options) <- tolower(names(options))
      if (!options$driver %in% drivers) stop("ODBC error IM002")
      calls[[length(calls) + 1L]] <<- options
      connection
    },
    .package = "DBI"
  )
  testthat::local_mocked_bindings(
    .icca_keystore_value = function(key) {
      switch(key,
        db.iccaped.srv = "server.example",
        db.iccaped.port = "1444",
        db.iccaped.usr = "test-user",
        db.iccaped.pwd = "test-password",
        stop("Unexpected keystore key")
      )
    },
    .icca_execute = function(connection, sql, params) tibble::tibble(n = 1L),
    .icca_disconnect = function(connection) invisible(TRUE),
    .icca_catalog_rows = function(connection) {
      tibble::tibble(
        schema_name = "dbo", object_name = "D_Encounter", type = "table",
        n_columns = 1L, has_encounter_id = TRUE, has_patient_id = FALSE,
        has_episode_id = FALSE
      )
    },
    .package = "redsan"
  )

  expect_identical(icca_query("SELECT 1 AS n", instance = "ped"), tibble::tibble(n = 1L))
  expect_identical(icca_catalog(instance = "ped", columns = "none")$object_name, "D_Encounter")

  microsoft <- list(
    driver = "SQL Server", server = "tcp:server.example,1444", database = "CISReportingDB",
    uid = "test-user", pwd = "test-password"
  )
  expect_identical(calls, list(microsoft, microsoft))

  drivers <- c("ODBC Driver 18 for SQL Server", "FreeTDS", "SQL Server")
  expect_identical(db_connect("icca", instance = "ped", tds_version = "7.3"), connection)
  expect_identical(calls[[3L]], list(
    driver = "FreeTDS", server = "server.example", port = 1444L,
    database = "CISReportingDB", uid = "test-user", pwd = "test-password", tds_version = "7.3"
  ))
  expect_identical(
    db_connect("icca", instance = "ped", driver = "SQL Server"), connection
  )
  expect_identical(calls[[4L]], microsoft)

  drivers <- c("ODBC Driver 18 for SQL Server", "SQL Server")
  expect_identical(db_connect("icca", instance = "ped"), connection)
  microsoft$driver <- drivers[[1L]]
  expect_identical(calls[[5L]], microsoft)

  drivers <- "FreeTDS for SQL Server"
  calls <- list()
  expect_identical(db_connect("icca", instance = "ped", driver = drivers), connection)
  expect_identical(calls, list(list(
    driver = drivers, server = "server.example", port = 1444L,
    database = "CISReportingDB", uid = "test-user", pwd = "test-password", tds_version = "7.4"
  )))

  drivers <- "PostgreSQL"
  expect_error(db_connect("icca", instance = "ped"), "No supported ICCA ODBC driver")
})
