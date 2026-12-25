# dictionary.csv against the database that scripts/update.R publishes.
if (!exists("read_dictionary", mode = "function")) {
  source(file.path(.repo_root, "scripts", "dictionary.R"))
}

test_that("the release describes every table and column", {
  # The hourly job sets this: a missing description must not cost a scrape.
  skip_if(nzchar(Sys.getenv("SKIP_DICTIONARY_TEST")), "SKIP_DICTIONARY_TEST is set")
  dir <- withr::local_tempdir()
  r <- run_update_script(dir)
  expect_equal(r$status, 0L, info = paste(r$out, collapse = "\n"))
  rows <- read_dictionary(file.path(.repo_root, "dictionary.csv"))
  con <- open_published(dir)
  expect_setequal(setdiff(DBI::dbListTables(con), "sqlite_sequence"),
                  c("queue_snapshots", "queue_scrapes", "queue_folder_reads",
                    "queue_submissions", "queue_history_daily", "queue_stats",
                    "queue_archive_episodes", "queue_archive_reads", "data_dictionary"))
  expect_equal(dictionary_problems(con, rows), character(0))
  expect_equal(DBI::dbReadTable(con, "data_dictionary"), rows)
  m <- jsonlite::fromJSON(file.path(dir, "manifest.json"), simplifyVector = FALSE)
  expect_equal(m$tables$data_dictionary, nrow(rows))
  # A corrected text may have fewer rows, so the next run is not held to them.
  expect_false("data_dictionary" %in% names(m$coverage))
})

# With a dictionary of its own, so that a fault in dictionary.csv cannot fail it.
test_that("a dictionary that cannot be read is a warning, and the last one stays", {
  repo <- withr::local_tempdir()
  file.copy(file.path(.repo_root, "scripts"), repo, recursive = TRUE)
  script <- file.path(repo, "scripts", "update.R")
  csv <- file.path(repo, "dictionary.csv")
  dir <- withr::local_tempdir()
  writeLines(c('"table_name","column_name","description","unit","null_means","source"',
               '"queue_scrapes","","One row per scrape.","","",""'), csv)
  r <- run_update_script(dir, script = script)
  expect_equal(r$status, 0L, info = paste(r$out, collapse = "\n"))

  writeLines('"table_name","description"', csv)
  Sys.sleep(1.1)  # the next scrape needs another snapshot time
  r <- run_update_script(dir, script = script)
  expect_equal(r$status, 0L, info = paste(r$out, collapse = "\n"))
  expect_true(any(grepl("^::warning::data_dictionary not written: .*no column", r$out)))
  con <- open_published(dir)
  expect_equal(DBI::dbGetQuery(con, "SELECT description FROM data_dictionary")$description,
               "One row per scrape.")
  expect_equal(DBI::dbGetQuery(con, "SELECT COUNT(*) AS n FROM queue_scrapes")$n, 2L)
  # The notes count the descriptions that are still there.
  expect_true("**Tables and columns described:** 1" %in%
                readLines(file.path(dir, "release_notes.md")))
})

test_that("a missing description fails a pull request and not the hourly run", {
  workflow <- function(file) readLines(file.path(.repo_root, ".github", "workflows", file))
  suite <- "        run: Rscript tests/testthat.R"
  update <- workflow("update.yml")
  at <- which(update == suite)
  expect_length(at, 1L)
  expect_match(update[at - 1L], '^          SKIP_DICTIONARY_TEST: "true"$')

  tests <- workflow("tests.yml")
  expect_true(suite %in% tests)
  expect_true("  pull_request:" %in% tests)
  expect_false(any(grepl("SKIP_DICTIONARY_TEST:", tests, fixed = TRUE)))
})
