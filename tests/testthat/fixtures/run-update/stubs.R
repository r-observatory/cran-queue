# Loaded as R_PROFILE_USER when tests run scripts/update.R: CRAN's incoming
# area has the folders publish and archive, which list what ../ holds, and an
# empty pretest. No other address opens.
local({
  fixtures <- dirname(dirname(Sys.getenv("R_PROFILE_USER")))
  page <- function(name) readLines(file.path(fixtures, name))
  publish <- page("publish-listing.html")
  pages <- list(
    "https://cran.r-project.org/incoming/" =
      '<a href="archive/">archive/</a> <a href="pretest/">pretest/</a> <a href="publish/">publish/</a>',
    "https://cran.r-project.org/incoming/archive/" = page("archive-listing.html"),
    "https://cran.r-project.org/incoming/pretest/" =
      gsub("/incoming/publish", "/incoming/pretest", publish[!grepl("compressed.gif", publish)]),
    "https://cran.r-project.org/incoming/publish/" = publish)
  assign("url", function(description, ...) {
    if (is.null(pages[[description]])) stop("cannot open the connection to '", description, "'")
    textConnection(pages[[description]])
  }, envir = globalenv())
})
