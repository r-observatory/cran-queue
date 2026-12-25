# Runs scripts/update.R offline in dir and returns the exit status and the
# output lines. script is the update.R to run, for a test that needs another
# repository around it.
.update_script <- normalizePath(file.path("..", "..", "scripts", "update.R"))
.stub_profile <- normalizePath(file.path("fixtures", "run-update", "stubs.R"))

run_update_script <- function(dir, script = .update_script) {
  out <- withr::with_dir(dir, suppressWarnings(system2("Rscript",
    c(shQuote(script), "queue.db"), env = paste0("R_PROFILE_USER=", .stub_profile),
    stdout = TRUE, stderr = TRUE)))
  list(status = if (is.null(attr(out, "status"))) 0L else attr(out, "status"), out = out)
}

# Opens the database a release carries: queue-current.db.zst, decompressed.
open_published <- function(dir, frame = parent.frame()) {
  db <- file.path(withr::local_tempdir(.local_envir = frame), "published.db")
  status <- system2("zstd", c("-dq", shQuote(file.path(dir, "queue-current.db.zst")),
                              "-o", shQuote(db)))
  stopifnot(identical(status, 0L))
  con <- DBI::dbConnect(RSQLite::SQLite(), db)
  withr::defer(DBI::dbDisconnect(con), envir = frame)
  con
}
