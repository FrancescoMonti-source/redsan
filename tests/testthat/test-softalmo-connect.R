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
