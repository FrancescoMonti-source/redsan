# EDSAN data retrieval helpers
#
# This file contains a thin public wrapper (`get_edsan`) plus a set of focused
# helpers used to batch requests by time window or by ID list. The helper
# functions are intentionally small so the batching logic remains testable and
# composable.

# Time-window helpers
# These functions translate user-provided bounds into concrete batch windows.

# Larger bactibs date batches can return incomplete results with HTTP 200.
.bactibs_max_dates_per_request <- 7L

.edsan_parse_fields <- function(fields) {
  if (is.null(fields) || length(fields) == 0 || all(is.na(fields))) return(character())

  x <- as.character(fields)

  if (length(x) == 1) {
    x <- unlist(strsplit(x, ",", fixed = TRUE))
  }

  x <- trimws(x)
  x <- x[!is.na(x) & nzchar(x)]
  unique(x)
}

.edsan_make_periods <- function(start_date, end_date,
                                sep = ",", by = "6 months",
                                prefix = "", suffix = "",
                                end_inclusive = TRUE,
                                overlap_days = 0L,
                                max_days = NULL) {
  s <- lubridate::as_date(start_date)
  e <- lubridate::as_date(end_date)
  if (is.na(s) || is.na(e)) stop("start_date/end_date must be coercible to Date")
  if (s > e) {
    return(tibble::tibble(
      start = as.Date(character()),
      end   = as.Date(character()),
      period = character()
    ))
  }

  starts <- seq(from = s, to = e, by = by)
  overlap_days <- as.integer(overlap_days %||% 0L)
  if (overlap_days < 0L) stop("overlap_days must be >= 0")

  base_ends <- if (isTRUE(end_inclusive)) {
    c(starts[-1] - 1, e)
  } else {
    c(starts[-1], e)
  }
  ends <- pmin(base_ends + overlap_days, e)

  if (!is.null(max_days)) {
    chunks <- ceiling((as.integer(ends - starts) + 1L) / max_days)
    starts <- rep(starts, chunks) + (sequence(chunks) - 1L) * max_days
    ends <- pmin(rep(ends, chunks), starts + max_days - 1L)
  }

  tibble::tibble(
    start  = starts,
    end    = ends,
    period = paste0(
      prefix,
      format(starts, "%Y-%m-%d"),
      sep,
      format(ends, "%Y-%m-%d"),
      suffix
    )
  )
}

.edsan_extract_bounds <- function(x, allow_single_date = FALSE) {
  # Parse API-style date bounds into list(lo, hi)
  if (is.null(x) || length(x) == 0 || is.na(x)) return(list(lo = NULL, hi = NULL))
  x <- trimws(as.character(x))

  if (allow_single_date && grepl("^\\d{4}-\\d{2}-\\d{2}$", x)) {
    day <- as.Date(x, format = "%Y-%m-%d")
    return(list(lo = day, hi = day))
  }

  # range: "{YYYY-MM-DD,YYYY-MM-DD}"
  m <- stringr::str_match(x, "^\\{\\s*(\\d{4}-\\d{2}-\\d{2})\\s*,\\s*(\\d{4}-\\d{2}-\\d{2})\\s*\\}$")
  if (!is.na(m[1, 1])) {
    return(list(lo = as.Date(m[1, 2]), hi = as.Date(m[1, 3])))
  }

  m <- stringr::str_match(x, "^\\s*(\\d{4}-\\d{2}-\\d{2})\\s*,\\s*(\\d{4}-\\d{2}-\\d{2})\\s*$")
  if (!is.na(m[1, 1])) {
    return(list(lo = as.Date(m[1, 2]), hi = as.Date(m[1, 3])))
  }

  m <- stringr::str_match(
    x,
    "^\\s*[^0-9]*?(\\d{4}-\\d{2}-\\d{2})\\s*,\\s*(\\d{4}-\\d{2}-\\d{2})[^0-9]*\\s*$"
  )
  if (!is.na(m[1, 1])) {
    return(list(lo = as.Date(m[1, 2]), hi = as.Date(m[1, 3])))
  }

  # comparator: >YYYY-MM-DD or <YYYY-MM-DD
  m <- stringr::str_match(x, "^([<>])\\s*(\\d{4}-\\d{2}-\\d{2})$")
  if (!is.na(m[1, 1])) {
    d <- as.Date(m[1, 3])
    if (m[1, 2] == ">") return(list(lo = d, hi = NULL))
    if (m[1, 2] == "<") return(list(lo = NULL, hi = d))
  }

  list(lo = NULL, hi = NULL)
}

.edsan_normalize_date_query <- function(query, date_keys, prefix = "{", suffix = "}") {
  if (length(date_keys) == 0) return(query)

  for (key in date_keys) {
    val <- query[[key]]
    if (is.null(val) || length(val) == 0 || all(is.na(val))) next

    val_chr <- as.character(val)

    if (length(val_chr) >= 2 && all(stringr::str_detect(val_chr[1:2], "^\\d{4}-\\d{2}-\\d{2}$"))) {
      query[[key]] <- paste0(prefix, val_chr[[1]], ",", val_chr[[2]], suffix)
      next
    }

    val1 <- trimws(val_chr[[1]])
    if (stringr::str_detect(val1, "^\\d{4}-\\d{2}-\\d{2}\\s*,\\s*\\d{4}-\\d{2}-\\d{2}$")) {
      query[[key]] <- paste0(prefix, val1, suffix)
    }
  }

  query
}

.edsan_infer_batch_window <- function(module, query, batch_key, start_date = NULL, end_date = NULL,
                                    allow_single_date = FALSE) {
  if (!is.null(start_date) && !is.null(end_date)) {
    lo <- as.Date(start_date)
    hi <- as.Date(end_date)
    if (is.na(lo) || is.na(hi) || lo > hi) stop("Invalid start_date/end_date")
    return(list(start = lo, end = hi, inferred = FALSE))
  }

  if (module == "doceds") {
    b <- .edsan_extract_bounds(query[[batch_key]])
    if (is.null(b$lo) || is.null(b$hi) || b$lo > b$hi) {
      stop("missing_time_window: doceds requires ", batch_key, " bounds")
    }
    return(list(start = b$lo, end = b$hi, inferred = TRUE))
  }

  if (module == "pmsi") {
    b_datent  <- .edsan_extract_bounds(query[["DATENT"]])
    b_datsort <- .edsan_extract_bounds(query[["DATSORT"]])

    if (batch_key == "DATENT") {
      lo <- b_datent$lo
      hi <- b_datent$hi %||% b_datsort$hi
      if (is.null(lo) || is.null(hi) || lo > hi) {
        stop("missing_time_window: pmsi DATENT batching requires bounds")
      }
      return(list(start = lo, end = hi, inferred = TRUE))
    }

    if (batch_key == "DATSORT") {
      lo <- b_datsort$lo %||% b_datent$lo
      hi <- b_datsort$hi
      if (is.null(lo) || is.null(hi) || lo > hi) {
        stop("missing_time_window: pmsi DATSORT batching requires bounds")
      }
      return(list(start = lo, end = hi, inferred = TRUE))
    }

    stop("Unsupported batch_key for pmsi")
  }

  if (module %in% c("biol", "viro", "pancarte", "mouvement", "bact", "bactibs")) {
    b <- .edsan_extract_bounds(query[[batch_key]], allow_single_date = allow_single_date)
    if (is.null(b$lo) || is.null(b$hi) || is.na(b$lo) || is.na(b$hi) || b$lo > b$hi) {
      stop("missing_time_window: ", module, " requires ", batch_key, " bounds")
    }
    return(list(start = b$lo, end = b$hi, inferred = TRUE))
  }

  stop("infer_batch_window: module not supported")
}

.edsan_time_backoff_seq <- function(initial = "6 months", start = NULL) {
  ladder <- c("6 months", "3 months", "1 month", "2 weeks", "1 week", "1 day")
  i <- match(initial, ladder)
  if (!is.na(i)) return(ladder[i:length(ladder)])
  if (is.null(start)) return(ladder)

  start <- as.Date(start)
  next_start <- seq.Date(start, by = initial, length.out = 2L)[[2L]]
  if (next_start - start < 1) {
    stop("periods_by must advance by at least one day.", call. = FALSE)
  }
  smaller <- vapply(ladder, function(by) {
    seq.Date(start, by = by, length.out = 2L)[[2L]] < next_start
  }, logical(1))
  c(initial, ladder[smaller])
}

.edsan_time_batch_adaptive <- function(
    module, what, query,
    batch_key,
    start_date, end_date,
    fields = NULL,
    periods_prefix = "{", periods_suffix = "}",
    periods_end_inclusive = TRUE,
    periods_overlap_days = 0L,
    initial_by = "6 months",
    max_batches = 1000L,
    verbose = FALSE,
    progress_every = NULL,
    chunk_idx = NA_integer_,
    n_chunks = NA_integer_,
    batch_ids_key = NA_character_,
    n_in = NA_integer_,
    count_out_fn = NULL,
    return_audit = FALSE,
    bactibs_dates = FALSE
) {
  by_seq <- .edsan_time_backoff_seq(initial_by, if (bactibs_dates) start_date)
  if (bactibs_dates) {
    requested_fields <- .edsan_parse_fields(fields)
    if (length(requested_fields)) fields <- union(requested_fields, batch_key)
  }
  last_limit_error <- NULL

  id_part <- if (!is.na(chunk_idx) && !is.na(n_chunks)) {
    paste0("[", batch_ids_key %||% "ids", " ", chunk_idx, "/", n_chunks,
           if (!is.na(n_in)) paste0(" n_in=", n_in) else "", "] ")
  } else {
    ""
  }

  results <- list()
  audit <- list()
  current_start <- lubridate::as_date(start_date)
  final_end <- lubridate::as_date(end_date)

  for (by in by_seq) {
    if (is.na(current_start) || is.na(final_end) || current_start > final_end) {
      return(list(ok = TRUE, by = by, results = results, by_history = by_seq[1:match(by, by_seq)],
                  audit = dplyr::bind_rows(audit)))
    }

    single_dates <- bactibs_dates && identical(by, "1 day")
    periods <- .edsan_make_periods(
      current_start, final_end,
      by = by,
      prefix = periods_prefix,
      suffix = periods_suffix,
      end_inclusive = single_dates || isTRUE(periods_end_inclusive),
      overlap_days = if (single_dates) 0L else periods_overlap_days,
      max_days = if (bactibs_dates) .bactibs_max_dates_per_request
    )

    if (nrow(periods) > as.integer(max_batches)) {
      stop("time_batch_too_many_batches: ", nrow(periods),
           " batches requested at granularity '", by,
           "'. Narrow the time window or ",
           if (bactibs_dates) "increase max_time_batches." else "increase period size.")
    }

    progress_every <- if (isTRUE(verbose)) 1L else as.integer(progress_every %||% 25L)

    for (i in seq_len(nrow(periods))) {
      per <- periods$period[[i]]
      if (bactibs_dates) {
        days <- seq(periods$start[[i]], periods$end[[i]], by = "day")
        per <- paste(days, collapse = " OR ")
      } else if (module == "bact" && what == "data" && batch_key == "DATEPRELEV" &&
                 periods$start[[i]] == periods$end[[i]]) {
        per <- format(periods$start[[i]], "%Y-%m-%d")
      }

      if (isTRUE(verbose) && (i == 1L || i == nrow(periods) || (i %% progress_every) == 0L)) {
        message(id_part, "[call] ", by, " ", i, "/", nrow(periods),
                " [", format(periods$start[[i]]), "..", format(periods$end[[i]]), "]")
      }

      q <- query
      q[[batch_key]] <- per

      t0 <- proc.time()[[3]]
      tr <- .edsan_call(module, q, what, fields = fields)
      dt_ms <- as.integer(round((proc.time()[[3]] - t0) * 1000))

      if (tr$ok && bactibs_dates) {
        tr$value <- .bactibs_filter_dates(tr$value, days)
      }

      n_out <- NA_integer_
      if (tr$ok && is.function(count_out_fn)) {
        n_out <- tryCatch(as.integer(count_out_fn(tr$value)), error = function(e) NA_integer_)
      }

      if (isTRUE(return_audit)) {
        audit[[length(audit) + 1]] <- tibble::tibble(
          module = module,
          what = what,
          batch_key = batch_key,
          batch_ids_key = batch_ids_key %||% NA_character_,
          chunk_idx = chunk_idx,
          n_in = n_in,
          time_by = by,
          time_idx = i,
          time_n = nrow(periods),
          start = as.Date(periods$start[[i]]),
          end = as.Date(periods$end[[i]]),
          period = per,
          ok = tr$ok,
          n_out = n_out,
          dt_ms = dt_ms,
          error = if (tr$ok) NA_character_ else paste(tr$error, collapse = " "),
          kind = if (tr$ok) "ok" else if (.edsan_is_limit_error(tr$error)) "limit" else "error"
        )
      }

      if (isTRUE(verbose)) {
        if (tr$ok) {
          if (!is.na(n_out)) {
            message(id_part, "[ok]   ", by, " ", i, "/", nrow(periods),
                    " [", format(periods$start[[i]]), "..", format(periods$end[[i]]), "]",
                    " | n_out=", n_out, " | ", dt_ms, "ms")
          } else {
            message(id_part, "[ok]   ", by, " ", i, "/", nrow(periods),
                    " [", format(periods$start[[i]]), "..", format(periods$end[[i]]), "]",
                    " | ", dt_ms, "ms")
          }
        } else {
          message(id_part, "[err]  ", by, " ", i, "/", nrow(periods),
                  " [", format(periods$start[[i]]), "..", format(periods$end[[i]]), "]",
                  " | ", if (.edsan_is_limit_error(tr$error)) "LIMIT" else "ERROR",
                  " | ", dt_ms, "ms",
                  " | ", paste(tr$error, collapse = " "))
        }
      }

      if (!tr$ok) {
        if (!single_dates && .edsan_is_limit_error(tr$error)) {
          last_limit_error <- paste(tr$error, collapse = " ")
          current_start <- periods$start[[i]]
          if (isTRUE(verbose)) {
            message(id_part, "[backoff] LIMIT at ", by, " ", i, "/", nrow(periods),
                    " [", format(periods$start[[i]]), "..", format(periods$end[[i]]), "]",
                    " -> switching smaller granularity",
                    " | remaining_from=", format(current_start))
          }
          break
        }

        stop(paste0(
          if (single_dates) "daily_request_failed: module=" else "time_batch_failed_nonlimit: module=",
          module,
          ", batch_key=", batch_key,
          ", by=", by,
          ", period=", per,
          ". Underlying error: ",
          paste(tr$error, collapse = " ")
        ))
      }

      results[[length(results) + 1]] <- tr$value

      if (i == nrow(periods)) {
        return(list(ok = TRUE, by = by, results = results, by_history = by_seq[1:match(by, by_seq)],
                    audit = dplyr::bind_rows(audit)))
      }
    }

    if (!is.na(current_start) && current_start <= final_end) {
      next
    }

    return(list(ok = TRUE, by = by, results = results, by_history = by_seq[1:match(by, by_seq)],
                audit = dplyr::bind_rows(audit)))
  }

  stop(paste0(
    "time_batch_exhausted: even 1-day batches hit limit. ",
    "Last limit error: ", last_limit_error %||% "unknown"
  ))
}


# ID-batching helpers
# These functions decide when and how to split ID lists for safe API calls.

.edsan_choose_batch_ids_key <- function(query, candidates = c("ELTID", "EVTID", "PATID"),...) {
  present <- candidates[candidates %in% names(query)]
  if (length(present) == 0) return(NULL)

  n_ids <- purrr::map_int(present, function(k) {
    v <- query[[k]]
    if (is.null(v)) return(0L)
    length(.edsan_split_id_string(v))
  })

  present <- present[n_ids > 0]
  n_ids   <- n_ids[n_ids > 0]
  if (length(present) == 0) return(NULL)

  spec_order <- match(present, candidates)
  present[order(spec_order, -n_ids)][1]
}

# Identifiers are unique: one repeated across two ID chunks would be retrieved
# twice, and its rows duplicated.
.edsan_split_id_string <- function(x) {
  x <- x %||% character()
  x <- .edsan_as_identifier(x)
  x <- x[!is.na(x) & nzchar(x)]
  if (length(x) == 0) return(character())

  if (length(x) > 1) return(unique(x))

  s <- x[[1]]
  s <- stringr::str_replace_all(s, "\\s+OR\\s+", " ")
  parts <- unlist(stringr::str_split(s, "[\\s,;]+"))
  unique(parts[!is.na(parts) & nzchar(parts)])
}

.edsan_backend_function <- function(use_data_endpoint) {
  fn_name <- if (use_data_endpoint) {
    "d2im_wsc.get_edsan_data_as_dataframe"
  } else {
    "d2im_wsc.get_edsan_idtriplets_as_dataframe"
  }

  tryCatch(
    getExportedValue("d2imr", fn_name),
    error = function(e) {
      stop(
        "Package 'd2imr' is required for live EDSAN retrieval. ",
        "Install it in the EDSAN environment before calling edsan_get().",
        call. = FALSE
      )
    }
  )
}

.edsan_call <- function(module, query, what = c("data", "idtriplets"), fields = NULL, ...) {
  what <- match.arg(what)

  requested_fields <- .edsan_parse_fields(fields)
  core_triplets <- c("ELTID", "EVTID", "PATID")
  extra_fields <- setdiff(requested_fields, core_triplets)

  use_data_endpoint <- identical(what, "data") ||
    (identical(what, "idtriplets") && length(extra_fields) > 0)

  fn <- try(.edsan_backend_function(use_data_endpoint), silent = TRUE)
  if (inherits(fn, "try-error")) {
    return(list(ok = FALSE, value = NULL, error = as.character(fn)))
  }

  qry <- jsonlite::toJSON(query, auto_unbox = TRUE)

  args <- list(
    api_mod = module,
    api_query = qry,
    env = "edsan"
  )

  if (length(requested_fields) > 0 && "fields" %in% names(formals(fn))) {
    args$fields <- paste(requested_fields, collapse = ",")
  }

  res <- try(do.call(fn, args), silent = TRUE)

  if (inherits(res, "try-error")) {
    return(list(ok = FALSE, value = NULL, error = as.character(res)))
  }

  if (module == "bactibs" && identical(res, "Bad result")) {
    return(list(ok = FALSE, value = NULL, error = res))
  }

  if (is.list(res) && "error" %in% names(res)) {
    err_val <- res[["error"]]
    if (!is.null(err_val)) {
      err_msg <- as.character(err_val)
      err_msg <- err_msg[!is.na(err_msg) & nzchar(err_msg)]
      if (length(err_msg) > 0) {
        return(list(ok = FALSE, value = NULL, error = err_msg))
      }
    }
  }

  list(ok = TRUE, value = res, error = NULL)
}


.edsan_combine <- function(module, results, what = c("data", "idtriplets"), fields = NULL, ...) {
  what <- match.arg(what)

  requested_fields <- .edsan_parse_fields(fields)
  if (what == "idtriplets") {
    requested_fields <- unique(c("ELTID", "EVTID", "PATID", requested_fields))
  }

  select_requested <- function(df) {
    if (!is.data.frame(df)) return(df)
    if (length(requested_fields) == 0) return(df)

    keep <- intersect(requested_fields, names(df))
    df[, keep, drop = FALSE]
  }

  coerce_doceds_df <- function(result) {
    if (is.null(result)) return(NULL)
    if (is.data.frame(result)) return(result)
    if (is.list(result)) {
      if (!is.null(result$data) && is.data.frame(result$data)) return(result$data)
      if (!is.null(result$result) && is.data.frame(result$result)) return(result$result)
      if (!is.null(result$value) && is.data.frame(result$value)) return(result$value)
      if (length(result) > 0 && all(purrr::map_lgl(result, ~ is.data.frame(.x) || is.list(.x)))) {
        attempt <- tryCatch(dplyr::bind_rows(result), error = function(e) NULL)
        if (is.data.frame(attempt)) return(attempt)
      }
      attempt <- tryCatch(tibble::as_tibble(result), error = function(e) NULL)
      if (is.data.frame(attempt)) return(attempt)
    }
    NULL
  }

  if (what == "idtriplets") {
    rows <- purrr::compact(results)

    if (length(rows) == 0) {
      empty_cols <- requested_fields
      if (length(empty_cols) == 0) empty_cols <- c("ELTID", "EVTID", "PATID")
      out <- stats::setNames(vector("list", length(empty_cols)), empty_cols)
      out[] <- list(character())
      return(tibble::as_tibble(out))
    }

    df <- dplyr::bind_rows(rows)

    if (all(c("ELTID", "EVTID", "PATID") %in% names(df))) {
      df <- select_requested(df)
      return(dplyr::distinct(df))
    }

    nested_cols <- c("eltId", "evtId", "patId")
    if (all(nested_cols %in% names(df))) {
      out <- df
      if ("eltExt" %in% names(out)) {
        out <- tidyr::unnest(out, cols = c("eltExt", "eltId", "evtId", "patId"))
      } else {
        out <- tidyr::unnest(out, cols = c("eltId", "evtId", "patId"))
      }

      out <- dplyr::rename_with(
        out,
        ~ c("ELTID", "EVTID", "PATID"),
        .cols = c("eltId", "evtId", "patId")
      )

      out <- select_requested(out)
      out <- dplyr::distinct(out)
      return(out)
    }

    warning("idtriplets combine: unexpected shape returned by backend; returning bound rows as-is.")
    return(select_requested(df))
  }

  if (module == "doceds") {
    coerced <- purrr::map(results, coerce_doceds_df)
    dropped <- sum(purrr::map_lgl(results, ~ !is.null(.x)) & purrr::map_lgl(coerced, is.null))
    if (dropped > 0) {
      warning("Skipped ", dropped, " doceds batch result(s) that were not data frames.")
    }

    out <- dplyr::bind_rows(purrr::compact(coerced))
    out <- select_requested(out)
    return(dplyr::distinct(out))
  }

  kept <- purrr::compact(results)

  # BIOL and VIRO payloads normally arrive as lists of exams, which
  # `list_flatten()` merges across batches. A backend that answers with results
  # already in table form is equally valid -- `.biol_results()` accepts that
  # shape -- but flattening a data.frame explodes it into a bare list of columns
  # that the normalizer then drops, losing every row without a warning. Bind
  # those batches instead and let the normalizer see the table it supports.
  # PANCARTE record lists and table responses need the same distinction.
  if (module %in% c("biol", "viro", "pancarte", "mouvement", "bact", "bactibs") && length(kept) > 0 &&
      all(vapply(kept, is.data.frame, logical(1)))) {
    return(select_requested(dplyr::bind_rows(kept)))
  }

  out <- purrr::list_flatten(kept)
  if (is.data.frame(out)) {
    out <- select_requested(out)
  }
  out
}


.edsan_normalize_id_query <- function(query, batch_ids_key) {
  if (is.null(batch_ids_key)) return(query)
  if (batch_ids_key == "ELTID") {
    query[c("EVTID", "PATID")] <- NULL
  } else if (batch_ids_key == "EVTID") {
    query["PATID"] <- NULL
  }
  query
}

.edsan_count_out_units <- function(module, value, what = c("data", "idtriplets"),...) {
  what <- match.arg(what)
  if (is.null(value)) return(0L)

  if (what == "idtriplets") {
    if (is.data.frame(value)) return(as.integer(nrow(value)))
    return(0L)
  }

  if (module %in% c("pmsi", "biol", "viro")) {
    if (is.list(value) && !is.data.frame(value)) return(as.integer(length(value)))
  }

  if (module == "doceds") {
    if (is.data.frame(value)) {
      if ("DOC_ID" %in% names(value)) return(as.integer(dplyr::n_distinct(value$DOC_ID)))
      return(as.integer(nrow(value)))
    }
  }

  if (is.data.frame(value)) return(as.integer(nrow(value)))
  if (is.list(value)) return(as.integer(length(value)))
  0L
}

# Post-retrieval normalization step. Retrieval and normalization are separate
# concerns (the raw payload is the expensive, cacheable artifact), but for the
# common case -- `what = "data"` on a module that HAS a processor -- returning the
# analysis tables directly is what callers want, so `edsan_get()` chains the
# matching processor by default. `process = FALSE` is the escape hatch: it returns
# the raw list unchanged, for re-normalizing later with an updated redsan, auditing
# the payload, or holding the raw at a cache boundary. `idtriplets` has nothing to
# normalize and passes through regardless.
.edsan_maybe_process <- function(combined, module, what, process, source_policy = NULL) {
  if (!isTRUE(process) || !identical(what, "data")) return(combined)
  switch(module,
    doceds = doceds_normalize(combined),
    pmsi = if (is.null(source_policy)) {
      pmsi_normalize(combined)
    } else {
      pmsi_normalize(combined, source_policy = source_policy)
    },
    biol = biol_normalize(combined),
    viro = viro_normalize(combined),
    pancarte = pancarte_normalize(combined),
    mouvement = mouvement_normalize(combined),
    bact = bact_normalize(combined),
    bactibs = bactibs_normalize(combined),
    combined
  )
}

#' Retrieve EDSAN data with adaptive batching
#'
#' Calls the EDSAN API for one module and splits large requests by source time
#' and, when present, by native identifiers. Module date keys and default
#' batching keys are read from [edsan_source_catalog()], so validation follows the same
#' source contracts documented by the package.
#'
#' @param module EDSAN module to query: `"doceds"`, `"pmsi"`, `"biol"`, `"viro"`,
#'   `"pancarte"`, `"mouvement"`, `"bact"`, or experimental `"bactibs"`.
#' @param what Endpoint shape to request. `"data"` returns module payloads;
#'   `"idtriplets"` returns native identifier triplets unless extra `fields`
#'   require the data endpoint.
#' @param query Named list of EDSAN API query parameters.
#' @param start_date,end_date Optional explicit bounds for time batching. When
#'   omitted, bounds are inferred from the module-compatible date key in `query`.
#' @param periods_by Initial time chunk size passed to `seq.Date()`, for example
#'   `"6 months"`, `"1 month"`, or `"1 week"`. The shorthands `"month"`,
#'   `"week"`, and `"day"` mean one unit. For normalized `bactibs` data without
#'   an identifier filter, the default is `"1 day"`. Each period is split into
#'   requests with at most seven calendar dates joined by `OR`.
#' @param periods_prefix,periods_suffix Strings wrapped around generated API date
#'   ranges. Defaults produce `"{YYYY-MM-DD,YYYY-MM-DD}"`.
#' @param periods_end_inclusive If `TRUE`, adjacent generated periods do not
#'   share an endpoint day.
#' @param periods_overlap_days Non-negative number of days added to each period
#'   end. Use only when the backend query needs overlapping windows.
#' @param batch_key Date key used for time batching. Defaults by module:
#'   `RECDATE` for `doceds`, `DATENT` for `pmsi`, `DATEXAM` for `biol`,
#'   `DATEPRELEV` for `viro`, `bact`, and `bactibs`, `DATEMES` for `pancarte`,
#'   and `DATENT` for `mouvement`. For `bact`, an explicit `DATPRELEV` filter
#'   selects that key when `batch_key` is omitted.
#' @param batch_ids_key Identifier key used for ID batching. If `NULL`, one of
#'   `ELTID`, `EVTID`, or `PATID` is selected from `query` when present.
#' @param max_in_ids Maximum number of input identifiers per ID chunk.
#' @param max_time_batches Maximum number of generated time batches at one
#'   granularity before stopping.
#' @param return_audit If `TRUE`, return `list(data = ..., audit = ...)`.
#' @param batch_on_error_only If `TRUE`, try a single call first and fall back to
#'   time batching only for limit-style backend errors. For normalized
#'   `bactibs` date batches and `bact` with explicit `start_date` and `end_date`,
#'   start directly with time batching.
#' @param verbose If `TRUE`, emit a concise retrieval plan and per-batch status.
#' @param fields Optional character vector or comma-separated string of fields to
#'   request from the backend. For `module = "doceds"` with `what = "data"`,
#'   defaults to `PATID`, `EVTID`, `ELTID`, `PATAGE`, `PATSEX`, `PATBD`,
#'   `RECTYPE`, `RECDATE`, `SEJUM`, `SEJUF`, and `RECTXT`.
#' @param process If `TRUE` (default), a `what = "data"` payload for a module that
#'   has a processor is normalized before it is returned: `doceds` through
#'   [doceds_normalize()], `pmsi` through [pmsi_normalize()], `biol` through
#'   [biol_normalize()], `viro` through [viro_normalize()], and `pancarte` through
#'   [pancarte_normalize()], `mouvement` through [mouvement_normalize()], and
#'   `bact` through [bact_normalize()], and `bactibs` through
#'   [bactibs_normalize()]. Set `FALSE` to return the
#'   raw payload unchanged -- the escape hatch for re-normalizing later with an
#'   updated `redsan`, auditing the payload, or caching the raw. `idtriplets`
#'   results pass through either way.
#' @param source_policy Optional PMSI source policy passed to
#'   [pmsi_normalize()]. `NULL` uses its default (`"c_over_dw"`); `"all"` retains
#'   every PMSI source row in `main` and `diag` (`actes` always keeps them). An explicit value is valid only for
#'   `module = "pmsi"`, `what = "data"`, and `process = TRUE`.
#'
#' @return By default (`process = TRUE`), a `what = "data"` call returns the
#'   normalized tables: a `list(main, actes, diag)` for `pmsi`, and processed
#'   tibbles for `biol`, `viro`, `doceds`, `pancarte`, `mouvement`, `bact`, and `bactibs`. With `process = FALSE`, or
#'   for `what = "idtriplets"`, the raw data frame/list is returned instead. When
#'   `return_audit = TRUE`, a list with `data` (the value just described) and
#'   `audit`.
#'
#' @details
#' Supported module date keys are:
#' - `doceds`: `RECDATE`
#' - `pmsi`: `DATENT` and/or `DATSORT`
#' - `biol`: `DATEXAM`
#' - `viro`: `DATEPRELEV`
#' - `pancarte`: `DATEMES`
#' - `mouvement`: `DATENT` or `DATSORT` (provisional; verify with the backend)
#' - `bact`: `DATEPRELEV`. A one-day data batch sends a single date.
#'   `DATPRELEV` is also accepted as an explicit query or batch key.
#' - `bactibs`: `DATEPRELEV`. For normalized date ranges without an identifier
#'   filter, each batch enumerates the requested calendar dates. Use
#'   `periods_by = "1 week"` for weekly batches or `"1 day"` for individual dates.
#'   Rows outside the dates requested in each batch are removed, including for a
#'   single date passed in `query`. Raw range queries can return incomplete
#'   results from EDSAN.
#'
#' Retrieval (batching, raw source fetch) and normalization ([doceds_normalize()],
#' [pmsi_normalize()], [biol_normalize()], [viro_normalize()], [pancarte_normalize()], [mouvement_normalize()], [bact_normalize()], [bactibs_normalize()])
#' are separate concerns -- the raw payload is the expensive,
#' cacheable artifact -- but because a `what = "data"` call almost always wants the
#' analysis tables, `edsan_get()` chains the matching processor by default. Pass
#' `process = FALSE` to keep the two steps apart and hold the raw payload.
#'
#' Live retrieval requires the EDSAN client package `d2imr` to be installed in
#' the calling environment.
#'
#' @examples
#' \dontrun{
#' # Default: normalized PMSI tables straight out of the call.
#' pmsi <- edsan_get(
#'   module = "pmsi",
#'   what = "data",
#'   query = list(DATENT = c("2024-01-01", "2024-01-31")),
#'   fields = c("PATID", "EVTID", "ELTID", "DATENT", "DATSORT", "DALL")
#' )
#' pmsi$main
#'
#' # Keep every PMSI main and diag source row without breaking the retrieval
#' # and processing flow.
#' pmsi_all_sources <- edsan_get(
#'   module = "pmsi",
#'   what = "data",
#'   query = list(DATENT = c("2024-01-01", "2024-01-31")),
#'   source_policy = "all"
#' )
#'
#' # Escape hatch: keep the raw payload to (re)process yourself later.
#' raw_pmsi <- edsan_get(module = "pmsi", what = "data", process = FALSE,
#'                       query = list(DATENT = c("2024-01-01", "2024-01-31")))
#' pmsi <- pmsi_normalize(raw_pmsi)
#'
#' ids <- edsan_get(
#'   module = "biol",
#'   what = "idtriplets",
#'   query = list(DATEXAM = "{2024-01-01,2024-01-31}"),
#'   return_audit = TRUE
#' )
#' ids$audit
#' }
#'
#' @export
edsan_get <- function(
    module = c("doceds", "pmsi", "biol", "viro", "pancarte", "mouvement", "bact", "bactibs"),
    what = c("data", "idtriplets"),
    query = list(),
    start_date = NULL,
    end_date = NULL,
    periods_by = "6 months",
    periods_prefix = "{",
    periods_suffix = "}",
    periods_end_inclusive = TRUE,
    periods_overlap_days = 0L,
    batch_key = NULL,
    batch_ids_key = NULL,
    max_in_ids = 3500,
    max_time_batches = 1000,
    return_audit = FALSE,
    batch_on_error_only = FALSE,
    verbose = FALSE,
    fields = NULL,
    process = TRUE,
    source_policy = NULL
) {
  module <- match.arg(module, .edsan_supported_modules())
  what <- match.arg(what)

  if (!is.null(source_policy)) {
    if (!identical(module, "pmsi") || !identical(what, "data") || !isTRUE(process)) {
      stop(
        "`source_policy` is only valid for `module = \"pmsi\"`, ",
        "`what = \"data\"`, and `process = TRUE`.",
        call. = FALSE
      )
    }
    source_policy <- match.arg(source_policy, c("c_over_dw", "all"))
  }

  # Without this, the normalizer refuses the payload once it is downloaded.
  if (identical(module, "pmsi") && identical(what, "data") && isTRUE(process) &&
      !identical(source_policy, "all")) {
    requested_fields <- .edsan_parse_fields(fields)
    missing_fields <- setdiff(.pmsi_source_policy_columns, requested_fields)
    if ("SRC" %in% requested_fields && length(missing_fields) > 0) {
      stop(
        "`fields` asks for SRC, so the C-over-DW policy also needs: ",
        paste(missing_fields, collapse = ", "),
        ". Add them, or use `source_policy = \"all\"` or `process = FALSE`.",
        call. = FALSE
      )
    }
  }

  if (identical(module, "doceds") && identical(what, "data") && is.null(fields)) {
    fields <- c(
      "PATID", "EVTID", "ELTID", "PATAGE", "PATSEX", "PATBD",
      "RECTYPE", "RECDATE", "SEJUM", "SEJUF", "RECTXT"
    )
  }

  date_keys <- .edsan_all_date_keys()
  present_dates <- intersect(names(query), date_keys)
  query <- .edsan_normalize_date_query(query, present_dates, periods_prefix, periods_suffix)

  present_dates <- intersect(names(query), date_keys)
  .edsan_validate_date_keys(module, present_dates)

  if (is.null(batch_key)) {
    batch_key <- .edsan_default_batch_key(module)
    if (module == "bact" && "DATPRELEV" %in% present_dates) {
      batch_key <- "DATPRELEV"
    }
  } else if (!batch_key %in% .edsan_module_date_keys(module)) {
    stop(
      module,
      " module cannot batch on ",
      batch_key,
      "; supported date batch key(s): ",
      paste(.edsan_module_date_keys(module), collapse = ", "),
      ".",
      call. = FALSE
    )
  }

  if (is.null(batch_ids_key)) {
    batch_ids_key <- .edsan_choose_batch_ids_key(query, candidates = c("ELTID", "EVTID", "PATID"))
  }

  query <- .edsan_normalize_id_query(query, batch_ids_key)

  ids_all <- character()
  if (!is.null(batch_ids_key) && !is.null(query[[batch_ids_key]])) {
    ids_all <- .edsan_split_id_string(query[[batch_ids_key]])
  }

  id_chunks <- if (length(ids_all) == 0) {
    list(NULL)
  } else {
    split(ids_all, ceiling(seq_along(ids_all) / max_in_ids))
  }

  normalized_bactibs <- module == "bactibs" && what == "data" && isTRUE(process)
  if (missing(periods_by) || is.null(periods_by)) {
    periods_by <- if (normalized_bactibs && length(ids_all) == 0L) "1 day" else "6 months"
  }
  if (length(periods_by) == 1L && periods_by %in% c("month", "week", "day")) {
    periods_by <- paste("1", periods_by)
  }
  bactibs_dates <- normalized_bactibs &&
    (length(ids_all) == 0L || identical(periods_by, "1 day"))

  if (isTRUE(verbose)) {
    window0 <- try(.edsan_infer_batch_window(module, query, batch_key, start_date, end_date,
                                          allow_single_date = bactibs_dates), silent = TRUE)
    est_n_time <- NA_integer_
    est_total_calls <- NA_integer_
    if (!inherits(window0, "try-error")) {
      single_dates <- bactibs_dates && identical(periods_by, "1 day")
      est_n_time <- tryCatch({
        nrow(.edsan_make_periods(window0$start, window0$end,
                                 by = periods_by,
                                 prefix = periods_prefix,
                                 suffix = periods_suffix,
                                  end_inclusive = single_dates || isTRUE(periods_end_inclusive),
                                  overlap_days = if (single_dates) 0L else periods_overlap_days,
                                  max_days = if (bactibs_dates) .bactibs_max_dates_per_request))
      }, error = function(e) NA_integer_)
      if (!is.na(est_n_time)) {
        est_total_calls <- as.integer(length(id_chunks) * est_n_time)
      }
    }

    message("[plan] module=", module,
            " | what=", what,
            " | batch_key=", batch_key,
            if (!is.null(batch_ids_key) && length(ids_all) > 0) paste0(" | batch_ids_key=", batch_ids_key, " n_ids=", length(ids_all), " id_chunks=", length(id_chunks)) else " | no_ids",
            " | periods_by=", periods_by,
            if (!is.na(est_n_time)) paste0(" | time_chunks=", est_n_time) else "",
            if (!is.na(est_total_calls)) paste0(" | est_calls=", est_total_calls) else "")
  }

  audit <- vector("list", 0)
  results <- vector("list", 0)

  current_by <- periods_by

  for (chunk_idx in seq_along(id_chunks)) {
    chunk_ids <- id_chunks[[chunk_idx]]

    q <- query
    n_in <- NA_integer_
    if (!is.null(chunk_ids)) {
      n_in <- length(chunk_ids)
      q[[batch_ids_key]] <- paste(chunk_ids, collapse = " OR ")
    }

    window <- try(.edsan_infer_batch_window(module, q, batch_key, start_date, end_date,
                                          allow_single_date = bactibs_dates), silent = TRUE)

    if (inherits(window, "try-error")) {
      if (isTRUE(verbose)) {
        message("[single] chunk ", chunk_idx, "/", length(id_chunks),
                " | no time bounds found for batch_key=", batch_key,
                " -> single call")
      }
      tr <- .edsan_call(module, q, what, fields = fields)

      if (isTRUE(return_audit)) {
        audit[[length(audit) + 1]] <- tibble::tibble(
          module = module,
          what = what,
          batch_key = batch_key,
          batch_ids_key = batch_ids_key %||% NA_character_,
          chunk_idx = chunk_idx,
          n_in = n_in,
          strategy = "single",
          time_by = NA_character_,
          period = NA_character_,
          ok = tr$ok,
          error = if (tr$ok) NA_character_ else paste(tr$error, collapse = " ")
        )
      }

      if (!tr$ok) {
        stop(paste0(
          "missing_time_window: no usable time bounds for ", module,
          " (batch_key=", batch_key, ") and single-call failed. Underlying error: ",
          paste(tr$error, collapse = " ")
        ))
      }

      results[[length(results) + 1]] <- tr$value
      next
    }

    if (isTRUE(batch_on_error_only) && !bactibs_dates &&
        !(module == "bact" && !window$inferred)) {
      tr0 <- .edsan_call(module, q, what, fields = fields)

      if (isTRUE(return_audit)) {
        audit[[length(audit) + 1]] <- tibble::tibble(
          module = module,
          what = what,
          batch_key = batch_key,
          batch_ids_key = batch_ids_key %||% NA_character_,
          chunk_idx = chunk_idx,
          n_in = n_in,
          strategy = "probe",
          time_by = NA_character_,
          period = NA_character_,
          ok = tr0$ok,
          error = if (tr0$ok) NA_character_ else paste(tr0$error, collapse = " ")
        )
      }

      if (tr0$ok) {
        results[[length(results) + 1]] <- tr0$value
        next
      }

      if (!.edsan_is_limit_error(tr0$error)) {
        stop(paste0(
          "single_call_failed: ", module, " request failed for non-limit reason. ",
          "Underlying error: ", paste(tr0$error, collapse = " ")
        ))
      }
    }

    tb <- .edsan_time_batch_adaptive(
      module = module,
      what = what,
      query = q,
      batch_key = batch_key,
      start_date = window$start,
      end_date = window$end,
      fields = fields,
      periods_prefix = periods_prefix,
      periods_suffix = periods_suffix,
      periods_end_inclusive = periods_end_inclusive,
      periods_overlap_days = as.integer(periods_overlap_days %||% 0L),
      initial_by = current_by,
      max_batches = max_time_batches,
      verbose = verbose,
      chunk_idx = as.integer(chunk_idx),
      n_chunks = as.integer(length(id_chunks)),
      batch_ids_key = batch_ids_key %||% NA_character_,
      n_in = as.integer(n_in),
      count_out_fn = function(x) .edsan_count_out_units(module, x, what),
      return_audit = return_audit,
      bactibs_dates = bactibs_dates
    )

    if (isTRUE(return_audit) && !is.null(tb$audit) && is.data.frame(tb$audit) && nrow(tb$audit) > 0) {
      audit[[length(audit) + 1]] <- tb$audit
    }

    if (isTRUE(return_audit)) {
      audit[[length(audit) + 1]] <- tibble::tibble(
        module = module,
        what = what,
        batch_key = batch_key,
        batch_ids_key = batch_ids_key %||% NA_character_,
        chunk_idx = chunk_idx,
        n_in = n_in,
        strategy = "time",
        time_by = tb$by,
        period = NA_character_,
        ok = TRUE,
        error = NA_character_
      )
    }

    results[[length(results) + 1]] <- .edsan_combine(module, tb$results, what, fields = fields)

    if (!identical(tb$by, current_by)) {
      if (isTRUE(verbose)) {
        message("[plan] downgraded time granularity to '", tb$by, "' for remaining chunks")
      }
      current_by <- tb$by
    }
  }

  combined <- .edsan_combine(module, results, what, fields = fields)
  combined <- .edsan_maybe_process(
    combined,
    module,
    what,
    process,
    source_policy = source_policy
  )

  if (!return_audit) return(combined)

  list(data = combined, audit = dplyr::bind_rows(audit))
}

#' Deprecated generic EDSaN retrieval name
#'
#' @inheritParams edsan_get
#' @return The value returned by [edsan_get()].
#' @export
get_edsan <- function(
    module = c("doceds", "pmsi", "biol", "viro", "pancarte", "mouvement", "bact", "bactibs"),
    what = c("data", "idtriplets"),
    query = list(),
    start_date = NULL,
    end_date = NULL,
    periods_by = "6 months",
    periods_prefix = "{",
    periods_suffix = "}",
    periods_end_inclusive = TRUE,
    periods_overlap_days = 0L,
    batch_key = NULL,
    batch_ids_key = NULL,
    max_in_ids = 3500,
    max_time_batches = 1000,
    return_audit = FALSE,
    batch_on_error_only = FALSE,
    verbose = FALSE,
    fields = NULL,
    process = TRUE,
    source_policy = NULL
) {
  .redsan_deprecate("get_edsan", "edsan_get")
  edsan_get(
    module = module,
    what = what,
    query = query,
    start_date = start_date,
    end_date = end_date,
    periods_by = if (!missing(periods_by)) periods_by,
    periods_prefix = periods_prefix,
    periods_suffix = periods_suffix,
    periods_end_inclusive = periods_end_inclusive,
    periods_overlap_days = periods_overlap_days,
    batch_key = batch_key,
    batch_ids_key = batch_ids_key,
    max_in_ids = max_in_ids,
    max_time_batches = max_time_batches,
    return_audit = return_audit,
    batch_on_error_only = batch_on_error_only,
    verbose = verbose,
    fields = fields,
    process = process,
    source_policy = source_policy
  )
}
