suppressPackageStartupMessages(library(dplyr))
suppressPackageStartupMessages(library(purrr))
suppressPackageStartupMessages(library(stringr))
suppressPackageStartupMessages(library(httr))

expressions <- parse("app.R")
is_assignment <- function(expr, name) {
  is.call(expr) && identical(expr[[1]], as.name("<-")) &&
    identical(expr[[2]], as.name(name))
}
start <- which(vapply(expressions, is_assignment, logical(1), "state_path"))
delivery <- expressions[start:length(expressions)]

check_delivery <- function(statuses, confirmations, succeeds) {
  env <- new.env(parent = globalenv())
  for (expr in expressions) {
    if (is.call(expr) && identical(expr[[1]], as.name("<-")) &&
        is.call(expr[[3]]) && identical(expr[[3]][[1]], as.name("function"))) {
      eval(expr, env)
    }
  }
  state_file <- tempfile(fileext = ".rds")
  on.exit(unlink(state_file))
  previous <- tibble(alert_key = "old", alert_signature = "old")
  saveRDS(previous, state_file)
  env$alert_state_file <- function() state_file
  env$df_alert <- tibble(alert_key = "new", alert_signature = "new")
  env$now_berlin <- as.POSIXct("2026-12-08 12:00:00", tz = "Europe/Berlin")
  env$format_alert_item <- function(row) "test alert"
  env$split_telegram_message <- function(...) c("part one", "part two")
  sent <- 0L
  env$POST <- function(...) {
    sent <<- sent + 1L
    structure(list(
      status_code = statuses[[sent]],
      headers = list(`Content-Type` = "application/json"),
      content = charToRaw(if (confirmations[[sent]]) '{"ok":true}' else '{"ok":false}'),
      url = "https://example.test"
    ), class = "response")
  }
  error <- tryCatch({ eval(delivery, env); NULL }, error = identity)
  if (succeeds && !is.null(error)) stop(conditionMessage(error))
  stopifnot(identical(is.null(error), succeeds))
  expected <- if (succeeds) env$df_alert else previous
  stopifnot(identical(readRDS(state_file), expected))
  invisible(sent)
}

stopifnot(check_delivery(c(200L, 200L), c(TRUE, TRUE), TRUE) == 2L)
check_delivery(c(500L), c(FALSE), FALSE)
check_delivery(c(200L), c(FALSE), FALSE)
stopifnot(check_delivery(c(200L, 500L), c(TRUE, FALSE), FALSE) == 2L)
cat("Delivery checks passed\n")
