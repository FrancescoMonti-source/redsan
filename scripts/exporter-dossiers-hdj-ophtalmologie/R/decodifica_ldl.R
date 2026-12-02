decodifica_docx_ivt <- function(payload) {
  payload <- gsub("[[:space:]]", "", payload)
  if (nchar(payload) %% 4L != 0L || !grepl("^[A-Za-z0-9+/]+={0,2}$", payload)) {
    return(list(esito = "base64_non_valido"))
  }
  byte <- base64enc::base64decode(payload)
  if (length(byte) < 2L) return(list(esito = "base64_non_valido"))

  # The confirmed sample starts at zero-based offset 15. Try other zlib
  # headers in the same short prefix if the wrapper differs.
  pos <- seq_len(min(32L, length(byte) - 1L))
  cmf <- as.integer(byte[pos])
  flg <- as.integer(byte[pos + 1L])
  candidati <- pos[cmf %% 16L == 8L & cmf %/% 16L <= 7L &
                     (256L * cmf + flg) %% 31L == 0L]
  candidati <- c(intersect(16L, candidati), setdiff(candidati, 16L))

  tmp <- tempfile(fileext = ".zip")
  on.exit(unlink(tmp), add = TRUE)
  esito <- "zlib_non_trovato"
  for (i in candidati) {
    aperto <- tryCatch(
      suppressWarnings(memDecompress(byte[i:length(byte)], type = "gzip")),
      error = function(e) NULL
    )
    if (!length(aperto)) next
    esito <- "docx_non_riconosciuto"
    inizio <- grepRaw(as.raw(c(0x50, 0x4b, 0x03, 0x04)), aperto, fixed = TRUE)
    if (!length(inizio)) next
    docx <- aperto[inizio:length(aperto)]
    writeBin(docx, tmp)

    valido <- tryCatch({
      voci <- suppressWarnings(utils::unzip(tmp, list = TRUE))
      nomi <- c("[Content_Types].xml", "_rels/.rels", "word/document.xml")
      if (!all(nomi %in% voci$Name)) {
        FALSE
      } else {
        membro <- unz(tmp, nomi[[1L]], open = "rb")
        tipo <- tryCatch(
          readBin(membro, "raw", n = voci$Length[match(nomi[[1L]], voci$Name)]),
          finally = close(membro)
        )
        mime <- paste0("application/vnd.openxmlformats-officedocument.",
                       "wordprocessingml.document.main+xml")
        length(grepRaw(charToRaw(mime), tipo, fixed = TRUE)) > 0L
      }
    }, error = function(e) FALSE)
    if (valido) return(list(esito = "docx_valido", byte = docx, offset = i - 1L))
  }
  list(esito = esito)
}
