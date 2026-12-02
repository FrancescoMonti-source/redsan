.hdj_scrivi_xlsx <- function(wb, file) {
  bozza <- tempfile(fileext = ".xlsx")
  on.exit(unlink(bozza), add = TRUE)
  openxlsx::saveWorkbook(wb, bozza, overwrite = TRUE)

  parti <- zip::zip_list(bozza)$filename
  rels <- grep("^xl/worksheets/_rels/sheet[0-9]+\\.xml\\.rels$", parti, value = TRUE)
  # Alcune versioni di openxlsx dichiarano disegni vuoti che non sono nello ZIP.
  if (!length(rels) || any(grepl("^xl/drawings/[^/]+$", parti))) {
    if (!file.copy(bozza, file)) stop("Scrittura del file Excel fallita.")
    return(invisible(file))
  }

  scratch <- tempfile("hdj_xlsx_")
  stopifnot(dir.create(scratch))
  radice <- normalizePath(tempdir(), winslash = "/", mustWork = TRUE)
  scratch <- normalizePath(scratch, winslash = "/", mustWork = TRUE)
  stopifnot(startsWith(tolower(scratch), paste0(tolower(radice), "/")))
  on.exit(unlink(scratch, recursive = TRUE), add = TRUE)
  zip::unzip(bozza, exdir = scratch)
  for (rel in rels) {
    p <- file.path(scratch, rel)
    xml <- paste(readLines(p, warn = FALSE, encoding = "UTF-8"), collapse = "\n")
    xml <- gsub('<Relationship\\b[^>]*Target="\\.\\./drawings/[^"]+"[^>]*/>',
                "", xml, perl = TRUE)
    writeLines(xml, p, useBytes = TRUE)
  }
  p <- file.path(scratch, "[Content_Types].xml")
  xml <- paste(readLines(p, warn = FALSE, encoding = "UTF-8"), collapse = "\n")
  xml <- gsub('<Override\\b[^>]*PartName="/xl/drawings/[^"]+"[^>]*/>',
              "", xml, perl = TRUE)
  writeLines(xml, p, useBytes = TRUE)
  files <- parti[!endsWith(parti, "/")]
  zip::zipr(file, files, root = scratch, mode = "mirror", recurse = FALSE,
            include_directories = FALSE)
  invisible(file)
}
