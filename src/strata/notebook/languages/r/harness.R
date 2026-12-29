# Strata R cell harness.
#
# Counterpart to `src/strata/notebook/harness.py`. Reads a manifest
# JSON file path from argv[1], deserializes input variables, sources
# the cell body in a fresh environment with stdout/stderr captured,
# serializes consumed outputs, and writes `harness-result.json` to
# `output_dir`. The result envelope and on-disk file convention
# exactly mirror the Python harness so the parent's `_store_outputs`
# chain reuses unchanged.
#
# Usage: `Rscript harness.R <manifest_path>`
#
# Manifest shape (written by `CellExecutor._write_manifest`):
#   {
#     "source": "...",
#     "inputs": {<var>: {"content_type": "...", "path": "..."}},
#     "output_dir": "/tmp/.../",
#     "mounts": {<name>: {"uri": "...", "mode": "...", "local_path": "..."}},
#     "env": {<KEY>: <value>}
#   }
#
# Result envelope (written to `output_dir/harness-result.json`):
#   {
#     "success": true|false,
#     "variables": {<var>: SerializedPayload},
#     "displays": [],
#     "stdout": "...",
#     "stderr": "...",
#     "mutation_warnings": []
#     // on error:
#     // "error": "...", "traceback": "..."
#   }
#
# Where SerializedPayload mirrors the Python `serialize_value` output:
#   {"content_type": str, "file": str, "bytes": int, "preview": <jsonable>}

# Not in the global environment, where the cell's `<<-` would reach these names. The
# warm worker sources this file so too.
if (identical(environment(), globalenv())) {
  local({
    file <- sub("^--file=", "", grep("^--file=", commandArgs(), value = TRUE)[[1L]])
    source(gsub("~+~", " ", file, fixed = TRUE), local = new.env(parent = globalenv()))
  })
  quit(save = "no")
}

suppressPackageStartupMessages({
  library(jsonlite)
})

# Loaded lazily, only when a data.frame is actually serialized so a
# notebook with no tabular outputs doesn't pay the arrow import cost.
ARROW_LOADED <- FALSE
ensure_arrow <- function() {
  if (!ARROW_LOADED) {
    suppressPackageStartupMessages(library(arrow))
    ARROW_LOADED <<- TRUE
  }
}

# ---------------------------------------------------------------------------
# Argv + manifest
# ---------------------------------------------------------------------------

# Warm-pool mode: pool_worker.R sources this file with the manifest path
# pre-set in the global env (a sourced script can't receive argv). The
# override also suppresses the error-exit quit() below so the worker can
# relay the result line before exiting.
.strata_pool_mode <- exists(".strata_pool_manifest", envir = globalenv())

if (.strata_pool_mode) {
  manifest_path <- get(".strata_pool_manifest", envir = globalenv())
} else {
  args <- commandArgs(trailingOnly = TRUE)
  if (length(args) < 1) {
    cat("Usage: Rscript harness.R <manifest_path>\n", file = stderr())
    quit(status = 1, save = "no")
  }
  manifest_path <- args[[1]]
}
manifest <- jsonlite::read_json(manifest_path, simplifyVector = FALSE)
source_text <- if (is.null(manifest$source)) "" else manifest$source
output_dir <- if (is.null(manifest$output_dir)) "/tmp/strata_output" else manifest$output_dir
dir.create(output_dir, showWarnings = FALSE, recursive = TRUE)

# Write a structured `success:false` envelope and stop. Used when input
# deserialization fails (e.g. a Python-only artifact an R cell can't read) so
# the parent surfaces a clean error instead of scraping stderr for a missing
# manifest, symmetric with the Python harness's StrataRArtifactError path for
# the reverse (R-only RDS consumed from Python) direction. Field shape matches
# the exec-error envelope written at the bottom of this file.
emit_failure_result <- function(message) {
  result <- list(
    success = FALSE,
    error = message,
    traceback = message,
    variables = setNames(list(), character(0)),
    displays = list(),
    stdout = "",
    stderr = message,
    mutation_warnings = list()
  )
  jsonlite::write_json(
    result,
    file.path(output_dir, "harness-result.json"),
    auto_unbox = TRUE, pretty = TRUE, null = "null", force = TRUE
  )
}

# Warnings raised while deserializing inputs (before stdout/stderr sinks are
# installed). Replayed into the cell's stderr console after execution so they
# aren't lost to the bare process stderr. Currently: Python non-tabular Arrow
# shapes (numpy array / scalar) that flatten when read into R.
input_warnings <- character(0)

# ---------------------------------------------------------------------------
# Input deserialization
# ---------------------------------------------------------------------------
#
# Mirrors `harness.py:deserialize_inputs`. The Python side resolves the
# file path as `output_dir / spec$file` (the manifest carries a bare
# filename, not an absolute path), and we do the same so a manifest
# written by `_write_manifest` works for either harness unchanged.
#
# Content types we know about:
#
#   arrow/ipc              → tibble / data.frame via `arrow::read_ipc_stream`
#   json/object            → `from_json`: vectors and lists
#   application/x-r-rds    → arbitrary R value via `readRDS`, which stops
#                             before the JSON `write_rds` may put after it
#   pickle/object          → unreadable from R, raise with a clear message
#                             so the user knows to re-export from Python as
#                             a DataFrame for Arrow handoff
#   dir/manifest           → another cell's output folder: not readable yet
#   *                      → unknown: raise

# An array of scalars of one kind is a vector, null among them NA; the rest a list.
from_json <- function(parsed) {
  if (!is.list(parsed)) {
    return(parsed)
  }
  if (is.null(names(parsed)) && all(lengths(parsed) <= 1L)) {
    kinds <- setdiff(unique(vapply(parsed, typeof, character(1))), "NULL")
    if (length(kinds) == 1L && kinds != "list" || setequal(kinds, c("integer", "double"))) {
      parsed[vapply(parsed, is.null, logical(1))] <- NA
      return(unlist(parsed))
    }
  }
  lapply(parsed, from_json)
}

deserialize_input <- function(name, spec, output_dir) {
  ct <- spec$content_type
  file_name <- spec$file
  if (is.null(file_name) || identical(file_name, "")) {
    stop(sprintf("Input '%s' has no file path in manifest.", name))
  }
  full_path <- file.path(output_dir, file_name)

  if (identical(ct, "arrow/ipc")) {
    ensure_arrow()
    tbl <- arrow::read_ipc_stream(full_path, as_data_frame = FALSE)
    # Python stamps `strata.arrow.shape` ∈ table|tensor|scalar in the schema
    # metadata; only `table` round-trips faithfully into R. A numpy ndarray
    # (`tensor`) flattens to a 1-column data.frame and a typed scalar arrives
    # as a 1×1 frame, both silent without this. Best-effort: a metadata read
    # failure must never break an otherwise-valid handoff.
    shape <- tryCatch(tbl$schema$metadata[["strata.arrow.shape"]],
                      error = function(e) NULL)
    if (!is.null(shape) && !identical(shape, "table")) {
      input_warnings[[length(input_warnings) + 1L]] <<- sprintf(
        paste0(
          "strata: variable '%s' was produced in Python as a non-tabular ",
          "value (strata.arrow.shape=%s, e.g. a numpy array or scalar); R ",
          "receives it flattened into a data.frame. Re-export it as a pandas ",
          "DataFrame upstream for a faithful cross-language handoff."
        ),
        name, shape
      )
    }
    return(as.data.frame(tbl))
  }
  if (identical(ct, "json/object")) {
    return(from_json(jsonlite::fromJSON(full_path, simplifyVector = FALSE)))
  }
  if (identical(ct, "application/x-r-rds")) {
    return(readRDS(full_path))
  }
  if (identical(ct, "pickle/object")) {
    stop(sprintf(
      paste0(
        "Cannot consume Python-only artifact (variable '%s', ",
        "content_type=pickle/object) from R: the upstream Python cell stored ",
        "this value via pickle, which R cannot read. Re-export the upstream ",
        "as a pandas DataFrame / pyarrow Table (handed across as Arrow IPC) ",
        "or a JSON-serializable object for cross-language consumption."
      ),
      name
    ))
  }
  if (identical(ct, "dir/manifest")) {
    stop(sprintf(
      paste0(
        "Cannot read '%s', another cell's # @output_dir folder, from R: an R ",
        "cell cannot read another cell's output folder yet."
      ),
      name
    ))
  }

  stop(sprintf(
    paste0(
      "Cannot consume Python-only artifact (variable '%s', content_type=%s) ",
      "from R: this content type has no R reader. Re-export the upstream as a ",
      "pandas DataFrame / pyarrow Table (Arrow IPC) or a JSON-serializable ",
      "object for cross-language consumption."
    ),
    name, ifelse(is.null(ct), "<null>", ct)
  ))
}

cell_env <- new.env(parent = globalenv())

if (!is.null(manifest$inputs)) {
  input_error <- tryCatch(
    {
      for (name in names(manifest$inputs)) {
        assign(
          name,
          deserialize_input(name, manifest$inputs[[name]], output_dir),
          envir = cell_env
        )
      }
      NULL
    },
    error = function(e) e
  )
  if (!is.null(input_error)) {
    # A Python-only artifact (or otherwise unreadable input): emit a
    # structured failure and stop before opening the plot device / sinks,
    # so the parent reads a clean `success:false` result rather than
    # falling back to scraping stderr for a missing manifest.
    emit_failure_result(conditionMessage(input_error))
    quit(save = "no", status = 0L)
  }
}

# Mount paths bind as plain character vectors in the cell env, matching
# the Python harness's `inject_mounts` that injects a `pathlib.Path`
# string. R has no Path object, so we use the bare string.
if (!is.null(manifest$mounts)) {
  for (mount_name in names(manifest$mounts)) {
    local_path <- manifest$mounts[[mount_name]]$local_path
    if (!is.null(local_path)) {
      assign(mount_name, local_path, envir = cell_env)
    }
  }
}

# Env overrides via Sys.setenv. Note: this leaks process-wide because
# Rscript doesn't isolate env. That's the same behaviour as the
# Python harness (it leaks too; both run in a one-shot subprocess
# so the leak doesn't outlive the cell run).
if (!is.null(manifest$env)) {
  env_args <- list()
  for (key in names(manifest$env)) {
    val <- manifest$env[[key]]
    if (!is.null(val)) {
      env_args[[key]] <- as.character(val)
    }
  }
  if (length(env_args) > 0L) {
    do.call(Sys.setenv, env_args)
  }
}

# The cell runs in its notebook's work/, not beside notebook.toml. R started in the
# notebook's directory, so the notebook's own .Rprofile (renv activation) ran, never
# one a cell left in work/.
if (!is.null(manifest$work_dir)) {
  setwd(manifest$work_dir)
}

# ---------------------------------------------------------------------------
# Cell execution
# ---------------------------------------------------------------------------
#
# Capture stdout/stderr via `sink()` into files of the run directory, which
# `cell_paths/r.py` reads while the cell runs (`_CONSOLE_FILES`). Native code that
# writes directly to the C-level stderr bypasses R's sink. Accept
# that limitation for Phase 1; the Python harness has the same issue
# (PR-b3 in #26 mitigated it for batching but single-cell still has
# the gap).

stdout_path <- file.path(output_dir, "console.out")
stderr_path <- file.path(output_dir, "console.err")
stdout_conn <- file(stdout_path, open = "wt")
stderr_conn <- file(stderr_path, open = "wt")
# Raised before the sinks were installed.
writeLines(input_warnings, stderr_conn)

sink(stdout_conn, type = "output")
sink(stderr_conn, type = "message")

# Snapshot pre-execution bindings so we can detect rebinds. Without
# this, ``df <- transform(df, x = x + 1)`` looks like a no-op to the
# new-vars filter (the binding existed before) and the downstream
# cell silently consumes the stale upstream value.
pre_names <- ls(envir = cell_env)
pre_values <- list()
for (name in pre_names) {
  pre_values[[name]] <- get(name, envir = cell_env)
}

# Variables the analyzer marked as in-place mutations
# (``df$new_col <- ...``). These are always serialized as outputs
# even when ``identical()`` would still hold: the analyzer caught
# the mutation that R's value comparison can't.
mutation_set <- character(0)
if (!is.null(manifest$mutation_defines)) {
  mutation_set <- unlist(manifest$mutation_defines, use.names = FALSE)
  if (is.null(mutation_set)) mutation_set <- character(0)
}

exec_error <- NULL
# The calls the cell was in when it failed, and which of its expressions was running.
error_calls <- list()
running <- 0L

# What R names as the call of a condition raised at the top of the cell.
top_call <- quote(eval(expr, envir = cell_env))

name_of <- function(call) {
  if (is.function(call[[1L]])) "(function)" else deparse(call[[1L]], nlines = 1L)
}

# Without the harness's own calls, and those that raise the error.
calls_of_cell <- function(calls) {
  outer <- which(vapply(calls, identical, logical(1), top_call))
  if (length(outer) == 0L) {
    return(list())
  }
  calls <- calls[-seq_len(max(outer))]
  raising <- c("stop", "abort", "signal_abort", "signalCondition", ".handleSimpleError", "h", "(function)")
  while (length(calls) > 0L && name_of(calls[[length(calls)]]) %in% raising) {
    calls <- calls[-length(calls)]
  }
  calls
}

# The line of the innermost of `calls` that the cell itself wrote, one in the running
# expression before the same call elsewhere.
line_of <- function(calls, source, running) {
  parsed <- parse(text = source, keep.source = TRUE)
  statement <- attr(parsed, "srcref")[[running]]
  parse_data <- utils::getParseData(parsed)
  data <- parse_data[parse_data$token == "expr", ]
  elsewhere <- data$line1 < statement[[1L]] | data$line2 > statement[[3L]]
  data <- data[order(elsewhere), ]
  text <- utils::getParseText(parse_data, data$id)
  for (call in rev(calls)) {
    named <- startsWith(text, name_of(call))
    written <- vapply(text[named], function(one) {
      identical(parse(text = one, keep.source = FALSE)[[1L]], call)
    }, logical(1))
    if (any(written)) {
      return(data$line1[named][[which(written)[[1L]]]])
    }
  }
  statement[[1L]]
}

# `library()` in one cell attaches nothing in another. The installed packages that
# define `name`, those that pass on another's left out.
packages_with <- function(name) {
  has_it <- function(package) {
    info <- file.path(package, "Meta", "nsInfo.rds")
    if (!file.exists(info)) {
      return(FALSE)
    }
    info <- readRDS(info)
    imported <- unlist(lapply(info$imports, function(one) if (is.list(one)) one[[2L]]))
    name %in% info$exports && !(name %in% imported)
  }
  installed <- list.dirs(.libPaths(), recursive = FALSE)
  sort(unique(basename(installed[vapply(installed, has_it, logical(1))])))
}

error_message <- function(error) {
  # A condition of the cell's own may have no message, or one in another encoding.
  message <- enc2utf8(paste(as.character(conditionMessage(error)), collapse = "\n"))
  if (!validUTF8(message)) message <- iconv(message, "UTF-8", "UTF-8", sub = "byte")
  if (!nzchar(message)) message <- class(error)[[1L]]
  message <- sub("^<text>:([0-9]+):[0-9]+: ", "line \\1: ", message)
  missing <- regmatches(message, regexec('^could not find function "(.+)"$', message))[[1L]]
  found <- if (length(missing) == 2L) tryCatch(packages_with(missing[[2L]]), error = function(e) NULL)
  if (length(found) == 0L) {
    return(message)
  }
  sprintf(
    "%s\nIt is in %s. An R cell loads its own packages: put library(%s) in this one.",
    message, paste(utils::head(found, 3L), collapse = ", "), found[[1L]]
  )
}

# As R prints an error, with the line. `message` starts a line, where the notebook
# looks for a missing package's name.
error_report <- function(error, message) {
  if (running == 0L) {
    return(paste("Error at", message))
  }
  failed <- conditionCall(error)
  if (identical(failed, top_call)) failed <- NULL
  calls <- calls_of_cell(error_calls)
  line <- tryCatch(line_of(c(calls, failed), source_text, running), error = function(e) NULL)
  where <- if (!is.null(line)) sprintf(" at line %d", line)
  what <- if (!is.null(failed)) paste0(" in ", deparse(failed, nlines = 1L))
  names <- utils::head(vapply(calls, name_of, character(1)), 8L)
  paste0(
    "Error", where, what, ":\n", message,
    if (length(names) > 1L) paste0("\nCalls: ", paste(names, collapse = " -> "))
  )
}

# ---------------------------------------------------------------------------
# Plot capture device
# ---------------------------------------------------------------------------
# Open a PNG device so plots drawn during execution render to per-page
# files: base graphics (plot(), hist(), …), grid / ggplot / lattice (their
# print methods draw via grid), and low-level grid drawing (grid.draw(),
# grid.rect(), …). `%03d` makes the device write one file per page. A device
# on which nothing is drawn writes no file at all, so emptiness needs no
# special handling: the display step below picks up whatever files exist.
# Device-open is best-effort: if no usable graphics device is available the
# cell still runs, just without capture.
plot_capture_enabled <- FALSE
plot_device <- NULL
plot_width <- 800L
plot_height <- 600L
plot_pattern <- file.path(output_dir, "__rplot__%03d.png")
tryCatch(
  {
    grDevices::png(
      filename = plot_pattern,
      width = plot_width, height = plot_height, res = 96L
    )
    plot_device <- grDevices::dev.cur()
    plot_capture_enabled <- TRUE
  },
  error = function(e) {
    plot_capture_enabled <<- FALSE
  }
)

# ---------------------------------------------------------------------------
# Tables
# ---------------------------------------------------------------------------
# A visible data frame shows as the page's table, as a Python cell's does. A class
# with a print method of its own (`anova`, say) prints.

TABLE_CLASSES <- c("data.frame", "tbl_df", "tbl", "spec_tbl_df", "grouped_df", "rowwise_df", "data.table")

# In the order shown, each with the number of plots drawn before it.
tables <- list()

plots_drawn <- 0L
captured <- function() plot_capture_enabled && grDevices::dev.cur() == plot_device
# Several plots can share a page (`par(mfrow = )`), which is one picture.
setHook("before.plot.new", function(...) {
  if (captured() && graphics::par("page")) plots_drawn <<- plots_drawn + 1L
})
setHook("before.grid.newpage", function(...) {
  if (captured()) plots_drawn <<- plots_drawn + 1L
})
# `grid.draw()` opens a page and calls no hook. Most devices start its file then.
plots_so_far <- function() {
  max(plots_drawn, length(list.files(output_dir, pattern = "^__rplot__[0-9]+\\.png$")))
}

# `dt[, x := 1]` returns data.table's table and shows nothing.
is_update <- function(value, expr) {
  inherits(value, "data.table") && is.call(expr) && identical(expr[[1L]], quote(`[`)) &&
    length(expr) >= 4L && is.call(expr[[4L]]) && identical(expr[[4L]][[1L]], quote(`:=`))
}

is_table <- function(value) {
  is.data.frame(value) && all(class(value) %in% TABLE_CLASSES) && ncol(value) > 0L &&
    # `aggregate()` can make a column that is a matrix.
    !any(vapply(value, function(column) length(dim(column)) > 0L, logical(1)))
}

# What the page shows of a column: numbers and flags as they are, the rest as text.
# `write_json` names an infinite number.
table_cells <- function(column) {
  if (is.object(column) || !(is.numeric(column) || is.logical(column))) {
    column <- as.character(column)
  }
  lapply(column, function(cell) if (is.na(cell) && !is.nan(cell)) NULL else cell)
}

show_table <- function(value) {
  shown <- value
  value <- as.data.frame(value)
  # The page keys a row's cells by column.
  names(value) <- make.unique(names(value))
  # Arrow has no row names. Numbers are R's own.
  if (is.character(attr(value, "row.names"))) {
    names_first <- data.frame(rowname = row.names(value))
    names(names_first) <- utils::tail(make.unique(c(names(value), "rowname")), 1L)
    value <- cbind(names_first, value)
    row.names(value) <- NULL
  }
  filename <- sprintf("__table__%d.arrow", length(tables))
  filepath <- file.path(output_dir, filename)
  arrow::write_ipc_stream(value, filepath)
  first <- lapply(utils::head(value, 20L), table_cells)
  tables[[length(tables) + 1L]] <<- list(
    value = shown,
    after_plots = plots_so_far(),
    display = list(
      content_type = "arrow/ipc",
      file = filename,
      bytes = file.info(filepath)$size,
      rows = nrow(value),
      columns = as.list(names(value)),
      preview = lapply(seq_len(min(nrow(value), 20L)), function(row) {
        unname(lapply(first, `[[`, row))
      })
    )
  )
}

# Without `arrow`, or with a column it cannot hold, a data frame prints.
show_value <- function(value) {
  shown <- is_table(value) && tryCatch(
    {
      show_table(value)
      TRUE
    },
    error = function(e) FALSE
  )
  if (!shown) print(value)
}

# Evaluate each top-level expression and auto-print its *visible* value,
# mirroring the R console / a notebook REPL: a bare trailing `summary(df)`
# or `df` prints to stdout, and a bare ggplot / lattice object prints
# through a method that draws to the capture device (rendered as a PNG
# below). Invisible results (assignments, and `print(x)` / `plot(x)` which
# return invisibly) are not re-printed, so explicit plotting isn't
# double-drawn. Equivalent to `source(..., print.eval = TRUE)`.
# A warning shows when it is raised: R would hold it until the harness is done.
if (getOption("warn") == 0L) options(warn = 1L)
tryCatch(
  withCallingHandlers(
    {
      parsed <- parse(text = source_text)
      for (expr in parsed) {
        running <- running + 1L
        res <- withVisible(eval(expr, envir = cell_env))
        if (isTRUE(res$visible) && !is_update(res$value, expr)) {
          show_value(res$value)
        }
      }
    },
    warning = function(w) {
      if (getOption("warn") %in% 0:1 && identical(conditionCall(w), top_call)) {
        message("Warning: ", conditionMessage(w))
        invokeRestart("muffleWarning")
      }
    },
    error = function(e) {
      error_calls <<- as.list(sys.calls())
    }
  ),
  error = function(e) {
    exec_error <<- e
  }
)
# A cell that failed shows its console and no displays.
if (!is.null(exec_error)) {
  for (table in tables) try(print(table$value))
}

# Flush + close the capture device. Closing by device number leaves any
# device the cell opened itself untouched.
if (plot_capture_enabled) {
  # `invisible()`: `dev.off()` returns a visible value and this `if` is a
  # top-level expression, so without it Rscript auto-prints "null device 1"
  # into the captured stdout.
  invisible(tryCatch(grDevices::dev.off(plot_device), error = function(e) NULL))
}

# Restore default sinks BEFORE reading the captured files; otherwise
# `readLines` ends up writing to the same sink we're trying to drain.
sink(type = "message")
sink(type = "output")
close(stdout_conn)
close(stderr_conn)

stdout_text <- paste(readLines(stdout_path, warn = FALSE), collapse = "\n")
stderr_text <- paste(readLines(stderr_path, warn = FALSE), collapse = "\n")
unlink(stdout_path)
unlink(stderr_path)

# ---------------------------------------------------------------------------
# Output serialization
# ---------------------------------------------------------------------------
#
# Three content-type tiers, all matching the Python harness wire shape:
#
#   data.frame / tibble  → arrow/ipc          (cross-language readable)
#   vector / plain list  → json/object        (cross-language readable) when
#                          JSON gives an R cell the same value back, else
#                          application/x-r-rds with that JSON after it, for
#                          the readers that are not R
#   anything else        → application/x-r-rds  (Python cells refuse it)
#
# Each SerializedPayload has {content_type, file, bytes, preview}.

write_arrow <- function(value, output_dir, var_name) {
  ensure_arrow()
  filename <- paste0(var_name, ".arrow")
  filepath <- file.path(output_dir, filename)
  if (!inherits(value, "data.frame")) {
    value <- as.data.frame(value)
  }
  arrow::write_ipc_stream(value, filepath)
  preview_rows <- min(nrow(value), 5L)
  preview <- if (preview_rows > 0L) {
    utils::capture.output(print(utils::head(value, preview_rows)))
  } else {
    "(empty data.frame)"
  }
  list(
    content_type = "arrow/ipc",
    file = filename,
    bytes = file.info(filepath)$size,
    preview = paste(preview, collapse = "\n"),
    rows = nrow(value),
    # A list, so auto_unbox keeps a one-column frame's names an array.
    columns = as.list(names(value))
  )
}

# Doubles with every digit: jsonlite's own four decimals make a small p-value 0.
# Scalars come out as scalars, as Python's do.
to_json <- function(value, digits, auto_unbox = TRUE) {
  jsonlite::toJSON(value,
    auto_unbox = auto_unbox, digits = I(digits), na = "null", null = "null",
    json_verbatim = TRUE
  )
}

# Each element's JSON. `","` is never inside a string, whose own quotes are escaped.
json_elements <- function(value, digits) {
  out <- rep("null", length(value))
  present <- !is.na(value)
  array <- to_json(value[present], digits, auto_unbox = FALSE)
  if (is.character(value)) {
    inner <- substr(array, 3L, nchar(array) - 2L)
    # The end is marked, since strsplit drops an empty last one.
    split <- strsplit(paste0(inner, '","'), '","', fixed = TRUE)[[1L]]
    out[present] <- paste0('"', split, '"')
  } else {
    out[present] <- strsplit(substr(array, 2L, nchar(array) - 1L), ",", fixed = TRUE)[[1L]]
  }
  out
}

# jsonlite drops a vector's names. A list keeps them, at a call for each element.
names_kept <- function(value, digits) {
  if (is.object(value) || is.array(value)) {
    return(value)
  }
  if (is.list(value)) {
    return(lapply(value, names_kept, digits))
  }
  keys <- names(value)
  if (!(is.numeric(value) || is.logical(value) || is.character(value)) || length(keys) == 0L ||
    anyDuplicated(keys) || anyNA(keys) || !all(nzchar(keys))) {
    return(value)
  }
  pairs <- paste(json_elements(keys, digits), json_elements(unname(value), digits), sep = ":")
  structure(paste0("{", paste(pairs, collapse = ","), "}"), class = "json")
}


preview_of <- function(value) {
  if (is.null(value)) {
    "NULL"
  } else if (length(value) == 1L && is.atomic(value)) {
    format(value)
  } else if (is.list(value)) {
    sprintf("list of length %d", length(value))
  } else {
    sprintf("%s of length %d", class(value)[[1]], length(value))
  }
}

write_value <- function(value, output_dir, var_name) {
  json_of <- function(digits) {
    json <- tryCatch(to_json(names_kept(value, digits), digits), error = function(e) NULL)
    # Text read in another encoding has none that a reader could decode.
    if (is.null(json) || !validUTF8(json)) NULL else json
  }
  gives_it_back <- function(json) {
    !is.null(json) && identical(from_json(jsonlite::parse_json(json)), value)
  }
  # 15 digits read better; 17 hold every double. Asking takes longer than storing both
  # forms once a value is large.
  small <- utils::object.size(value) < 1e5
  json <- if (small) json_of(15)
  if (!small || !gives_it_back(json)) {
    json <- json_of(17)
    if (!small || !gives_it_back(json)) {
      return(write_rds(value, output_dir, var_name, json = json, same_bytes = small))
    }
  }
  filename <- paste0(var_name, ".json")
  filepath <- file.path(output_dir, filename)
  writeBin(charToRaw(enc2utf8(as.character(json))), filepath)
  list(
    content_type = "json/object",
    file = filename,
    bytes = file.info(filepath)$size,
    preview = preview_of(value)
  )
}

# `json` goes after the RDS, then its size and a mark: `serializer.json_beside_rds`.
write_rds <- function(value, output_dir, var_name, json = NULL, same_bytes = FALSE) {
  filename <- paste0(var_name, ".rds")
  filepath <- file.path(output_dir, filename)
  if (same_bytes) {
    # The same value is the same bytes on any machine: without compression, and with
    # 3.5.0 for the version of R that bytes 7 to 10 name.
    rds <- serialize(value, NULL, version = 2L)
    rds[7:10] <- as.raw(c(0L, 3L, 5L, 0L))
    writeBin(rds, filepath)
  } else {
    saveRDS(value, filepath)
  }
  if (!is.null(json)) {
    bytes <- charToRaw(enc2utf8(as.character(json)))
    end <- file(filepath, open = "ab")
    writeBin(c(bytes, charToRaw(sprintf("%016.0fSTRATAJSON", length(bytes)))), end)
    close(end)
  }
  list(
    content_type = "application/x-r-rds",
    file = filename,
    bytes = file.info(filepath)$size,
    preview = if (is.null(json)) {
      sprintf("R-only %s", paste(class(value), collapse = "/"))
    } else {
      preview_of(value)
    },
    r_only = is.null(json)
  )
}

holds_function <- function(value) {
  is.function(value) ||
    (is.list(value) && any(vapply(value, holds_function, logical(1))))
}

# A cell's function closes over the whole cell, data included. What is stored holds
# what it names, and what those name, and no more.
without_rest_of_cell <- function(fn) {
  kept <- new.env(parent = globalenv())
  pending <- list(fn)
  while (length(pending) > 0L) {
    current <- pending[[1L]]
    pending[[1L]] <- NULL
    named <- c(all.names(body(current)), unlist(lapply(formals(current), all.names)))
    for (name in setdiff(intersect(named, ls(cell_env, all.names = TRUE)), ls(kept, all.names = TRUE))) {
      found <- get(name, envir = cell_env)
      if (is.function(found) && identical(environment(found), cell_env)) {
        pending[[length(pending) + 1L]] <- found
        environment(found) <- kept
      }
      assign(name, found, envir = kept)
    }
  }
  environment(fn) <- kept
  fn
}

serialize_value <- function(value, output_dir, var_name) {
  if (is.function(value)) {
    if (!is.primitive(value) && identical(environment(value), cell_env)) {
      value <- without_rest_of_cell(value)
    }
    return(write_rds(value, output_dir, var_name))
  }
  if (inherits(value, "data.frame")) {
    return(write_arrow(value, output_dir, var_name))
  }
  # NULL is atomic only before R 4.4.
  if (is.null(value) || (is.atomic(value) && !is.matrix(value) && !is.array(value))) {
    return(write_value(value, output_dir, var_name))
  }
  # JSON would turn a function into its source text.
  if (is.list(value) && !is.object(value) && !holds_function(value)) {
    return(write_value(value, output_dir, var_name))
  }
  write_rds(value, output_dir, var_name)
}

# ---------------------------------------------------------------------------
# Display capture (plots)
# ---------------------------------------------------------------------------
# Re-home each captured page to the `__display__N.png` convention the
# parent's `_store_display_outputs` expects, and emit an image/png display
# payload in the same wire shape as the Python harness: base64 data URL in
# `inline_data_url`, `width` / `height`, `preview` NULL. A device with
# nothing drawn writes no file, so iterating the files that actually exist
# (with the per-file non-empty guard below) is all the emptiness handling
# needed; no page counting required.
plot_displays <- list()
if (plot_capture_enabled) {
  plot_files <- sort(list.files(
    output_dir,
    pattern = "^__rplot__[0-9]+\\.png$"
  ))
  display_index <- 0L
  for (pf in plot_files) {
    src_path <- file.path(output_dir, pf)
    size <- file.info(src_path)$size
    if (is.na(size) || size == 0) next
    target_name <- sprintf("__display__%d.png", display_index)
    target_path <- file.path(output_dir, target_name)
    file.rename(src_path, target_path)
    raw_bytes <- readBin(target_path, what = "raw", n = file.info(target_path)$size)
    plot_displays[[length(plot_displays) + 1L]] <- list(
      content_type = "image/png",
      file = target_name,
      bytes = file.info(target_path)$size,
      inline_data_url = paste0(
        "data:image/png;base64,", jsonlite::base64_enc(raw_bytes)
      ),
      width = plot_width,
      height = plot_height,
      preview = NULL
    )
    display_index <- display_index + 1L
  }
}

# Drop any stragglers (e.g. the trailing blank page an unused device writes
# on close) so they don't clutter output_dir.
invisible(unlink(list.files(
  output_dir,
  pattern = "^__rplot__[0-9]+\\.png$",
  full.names = TRUE
)))

displays <- plot_displays
for (shown in rev(tables)) {
  displays <- append(displays, list(shown$display), after = shown$after_plots)
}

result <- list(
  success = is.null(exec_error),
  variables = list(),
  displays = displays,
  stdout = stdout_text,
  stderr = stderr_text,
  mutation_warnings = list()
)

if (is.null(exec_error)) {
  # Pick variables to serialize. Mirrors ``harness.py``'s three-way
  # rule so downstream cells see rebinds + in-place mutations, not
  # just brand-new names:
  #
  #   1. Name didn't exist before the cell ran (new binding).
  #   2. Name existed before, but the post-execution value is not
  #      ``identical()`` to the pre-execution value (rebind /
  #      replacement; covers ``df <- transform(df, ...)`` where R
  #      hands back a new data.frame, which our previous
  #      ``setdiff(post, pre)`` silently dropped).
  #   3. Name was flagged by the analyzer as an in-place mutation
  #      (``df$col <- ...``): ``identical()`` still holds because
  #      R copy-on-modify happens inside the same binding, but the
  #      DAG marked it as a write.
  post_names <- ls(envir = cell_env)
  emit_names <- character(0)
  for (name in post_names) {
    if (!(name %in% pre_names)) {
      emit_names <- c(emit_names, name)
    } else if (name %in% mutation_set) {
      emit_names <- c(emit_names, name)
    } else {
      current <- get(name, envir = cell_env)
      prior <- pre_values[[name]]
      if (!identical(current, prior)) {
        emit_names <- c(emit_names, name)
      }
    }
  }

  for (var_name in emit_names) {
    value <- get(var_name, envir = cell_env)
    payload <- tryCatch(
      serialize_value(value, output_dir, var_name),
      error = function(e) {
        list(error = conditionMessage(e), type = paste(class(value), collapse = "/"))
      }
    )
    result$variables[[var_name]] <- payload
  }
} else {
  result$error <- error_message(exec_error)
  result$traceback <- error_report(exec_error, result$error)
}

# jsonlite serializes an empty R `list()` as a JSON array `[]`, but the
# parent's `_parse_result` does `variables.items()` and needs a JSON object
# `{}`. A named empty list serializes as `{}`. Without this a cell that
# binds no variables (e.g. a plot-only cell) crashes the parse with
# "'list' object has no attribute 'items'". (`displays` /
# `mutation_warnings` are genuinely arrays, so they stay `[]`.)
if (length(result$variables) == 0L) {
  result$variables <- setNames(list(), character(0))
}

result_path <- file.path(output_dir, "harness-result.json")
jsonlite::write_json(
  result,
  result_path,
  auto_unbox = TRUE,
  pretty = TRUE,
  digits = NA,
  null = "null",
  force = TRUE
)

if (!is.null(exec_error) && !.strata_pool_mode) {
  # Match the Python harness: exit non-zero on error so the parent
  # sees the failure shape even if it doesn't parse result.json.
  # Pool mode skips this: the worker must still relay the result line
  # (which carries success=false) over the stdout protocol.
  quit(status = 1, save = "no")
}
