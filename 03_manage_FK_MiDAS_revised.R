# ============================================================================
# 03_manage_FK_MiDAS.R (revised for your December delfall code) | raks_2020_2021_status_quarto
# Run AFTER the RTB/BASE/death/migration/LISA cohort has been saved.
# Replaces Part B of rebuild_RTB2020_MiDAS_LISA_with_base.R and scripts 04/05.
# Uses familiar Arrow + data.table; no new processing framework.
# ============================================================================
library(arrow)
library(data.table)
library(dplyr)
library(lubridate)
options(arrow.unsafe_metadata = FALSE)

# 01. SETTINGS ---------------------------------------------------------------
# Change only these paths if needed. Environment variables take precedence.
# Keep all individual-level files inside the approved secure environment.
parquet_base <- Sys.getenv("PARQUET_BASE", 
  unset = "/safe/data/ANDRA_PROJEKT/20260818_anb/data_parquet")
cohort_dir <- file.path(parquet_base, "derived_2020_cohort")
cohort_file <- Sys.getenv("MIDAS_COHORT_FILE",
  unset = file.path(cohort_dir, "cohort2020_death_migration_lisa.parquet"))
output_dir <- Sys.getenv("MIDAS_OUTPUT_DIR", unset = file.path(cohort_dir, "midas"))
dir.create(output_dir, recursive = TRUE, showWarnings = FALSE)
path_fk_sjp <- file.path(parquet_base, "fk_dfall_sjp")
path_fk_dp  <- file.path(parquet_base, "fk_dfall_sa/fk_dfall_sa.parquet")

fu_start <- as.IDate("2021-01-01")
fu_end   <- as.IDate("2021-12-31")
years <- 2019:2021
minimum_age <- 16L       # age attained in 2020; user specified >15 years
long_sa_days <- 60L     # provisional threshold: inclusive fall duration
srtw_months <- 3L       # calendar months, NOT fixed 90 days
# Set TRUE to recompute the expensive whole-history files; FALSE leaves
# existing whole-history outputs untouched (the report does not require them).
# The raw sources are still read for the clipped 2021 and spell-level outputs.
rebuild_history <- TRUE
# Save the selected, cohort-restricted delfall rows for reuse, if desired.
# These files can be large. Raw registers are never overwritten.
save_delfall <- FALSE
# Preserve your extracted rows by default. Overlaps are flagged below.
# TRUE removes exact duplicates across the selected columns (not lop_nr).
remove_identical_delfall <- FALSE
# Preliminary ICD grouping; confirm with your protocol before publication.
# M00-M99; F32-F33 and F40-F43. Other CMD definitions are possible.
cmd_prefix <- c("F32", "F33", "F40", "F41", "F42", "F43")
# Primary SA diagnosis field from your supplied variable list.
sa_diagnosis_var <- "diagnos_kod"
# If benefit codes include non-compensated placeholders, specify valid codes
# after consulting the source codebook. NULL retains all records as supplied.
sa_benefit_codes <- NULL
dp_benefit_codes <- NULL

# 02. IMPORT FUNCTION --------------------------------------------------------
# Use direct read_parquet for one file; open_dataset only for a directory.
# Clearing restored key/index metadata avoids reusing potentially stale indexes.
read_parquet_dt <- function(path, selected_vars = NULL) {
  if (dir.exists(path)) {
    ds <- arrow::open_dataset(path, format = "parquet")
    if (!is.null(selected_vars)) {
      ds <- dplyr::select(ds, dplyr::all_of(selected_vars))
    }
    DT <- dplyr::collect(ds)
  } else if (file.exists(path) && grepl("\\.parquet$", path, ignore.case = TRUE)) {
    if (is.null(selected_vars)) {
      DT <- arrow::read_parquet(path)
    } else {
      DT <- arrow::read_parquet(path, col_select = dplyr::all_of(selected_vars))
    }
  } else stop("Invalid Parquet path: ", path)
  setDT(DT)
  setkey(DT, NULL)
  setindex(DT, NULL)
  DT
}

# Save without data.table-specific table attributes (key/index/selfref).
# setDF()/setDT() change the container by reference, not the column values.
# Restore data.table on exit, also if writing fails.
write_midas_parquet <- function(DT, path, compression = "zstd") {
  setDF(DT)
  on.exit(setDT(DT), add = TRUE)
  arrow::write_parquet(DT, path, compression = compression)
  invisible(path)
}

# 03. FIXED COHORT AND FOLLOW-UP ----------------------------------------------
# Do not recreate RTB or redo LISA. Read only the columns required here.
cohort <- read_parquet_dt(cohort_file, c(
  "lop_nr", "sex", "age_2020", "death_date", "first_emigration_date",
  "last_observed_date", "observation_days", "syss_stat19_bl", "syss_stat19_fu",
  "raks_forvink_bl", "raks_forvink_fu", "raks_huvudanknytning_bl",
  "raks_huvudanknytning_fu", "raks_andel_forvink_bl", "raks_andel_forvink_fu"
))
# Requires the latest saved cohort with 2021-only death and emigration dates.
stopifnot(!anyNA(cohort$lop_nr), !anyDuplicated(cohort$lop_nr))
# The saved cohort already defines eligibility (>15 years at baseline).
# Do not silently change its membership in MiDAS management.
if (!nrow(cohort)) stop("The saved RTB 2020 cohort is empty.")
cohort[, `:=`(death_date = as.IDate(death_date),
              first_emigration_date = as.IDate(first_emigration_date),
              last_observed_date = as.IDate(last_observed_date))]
# A historical date must not censor follow-up. Stop rather than silently using
# an old cohort with historical first emigration / reused identity dates.
if (cohort[!is.na(death_date) & !between(death_date, fu_start, fu_end), .N] ||
    cohort[!is.na(first_emigration_date) &
           !between(first_emigration_date, fu_start, fu_end), .N]) {
  stop("Save your updated cohort with death and first emigration restricted to 2021.")
}
# Use the authoritative cohort variables; do not calculate them again.
stopifnot(!anyNA(cohort$last_observed_date), !anyNA(cohort$observation_days))
cohort[, followup_end_reason := fcase(
  !is.na(death_date) & !is.na(first_emigration_date) & death_date == first_emigration_date, "Death and emigration (same day)",
  !is.na(death_date) & (is.na(first_emigration_date) | death_date < first_emigration_date), "Death",
  !is.na(first_emigration_date), "Emigration", default = "Administrative end")]
setkey(cohort, lop_nr)
baseline_ids <- cohort[, .(lop_nr)]
N_BASELINE <- nrow(cohort)
message("Fixed eligible cohort: ", format(N_BASELINE, big.mark = ","))

# SYSS and RAKS are supporting evidence, NOT proof of work during the gap.
cohort[, `:=`(
  employed_bl = fcase(syss_stat19_bl == 1, 1L,
                       syss_stat19_bl %in% c(5, 6), 0L, default = NA_integer_),
  employed_fu = fcase(syss_stat19_fu == 1, 1L,
                       syss_stat19_fu %in% c(5, 6), 0L, default = NA_integer_),
  work_income_bl = as.integer(raks_forvink_bl > 0),
  work_income_fu = as.integer(raks_forvink_fu > 0)
)]

# 04. GENERIC FK EXTRACTION (previous section 29) ----------------------------
# Separate lists from your December R code. SA = sickness absence (SJP),
# DP = disability pension (SA in the FK source directory naming).
sa_vars <- c(
  "lop_nr", "omfattning", "dagbelopp",
  "del_from_datum", "del_tom_datum",
  "fall_from_datum", "fall_from_datum2", "fall_tom_datum",
  "del_dagar_tot", "del_dagar_brutto", "del_dagar_netto",
  "del_belopp_brutto", "fall_dagar_tot", "forsakradtyp_kod", "diagnos_kod"
)

dp_vars <- c(
  "lop_nr", "forman_kod", "delforman_kod", "omfattning", "manbelopp",
  "diagnos1_kod", "diagnos2_kod", "del_from_datum", "del_tom_datum",
  "fall_from_datum", "fall_tom_datum", "del_dagar_brutto", "del_dagar_netto",
  "del_belopp_brutto", "del_belopp_gar_brutto", "del_belopp_ink_brutto", "manader"
)

extract_fk_spells <- function(path, selected_vars, baseline_ids, benefit_codes = NULL) {
  # The explicitly selected columns must exist; do not silently substitute NA.
  # Add forman_kod only if a benefit-code restriction is explicitly requested.
  if (!is.null(benefit_codes)) selected_vars <- unique(c(selected_vars, "forman_kod"))
  DT <- read_parquet_dt(path, selected_vars)
  DT <- DT[lop_nr %in% baseline_ids$lop_nr & !is.na(lop_nr)]
  if (!is.null(benefit_codes)) DT <- DT[forman_kod %in% benefit_codes]

  # Convert dates explicitly, as in your existing extraction function.
  DT[, `:=`(
    fall_from_datum = as.IDate(fall_from_datum),
    fall_tom_datum  = as.IDate(fall_tom_datum),
    del_from_datum  = as.IDate(del_from_datum),
    del_tom_datum   = as.IDate(del_tom_datum)
  )]
  # Extent must be a fraction 0-1; missing/invalid extent is unknown.
  DT[, `:=`(omfattning = as.numeric(omfattning),
            del_dagar_brutto = as.numeric(del_dagar_brutto),
            del_dagar_netto = as.numeric(del_dagar_netto))]
  DT[!is.na(omfattning) & !between(omfattning, 0, 1), omfattning := NA_real_]

  # Unlike LISA, repeated lop_nr are expected and must NOT be removed.
  if (remove_identical_delfall) DT <- unique(DT)
  setorder(DT, lop_nr, fall_from_datum, fall_tom_datum, del_from_datum, del_tom_datum)
  # Globally unique spell IDs are needed because the diagnosis and adjusted
  # start-date joins below use spell_id alone. They represent the same cases
  # as rleid(fall_from_datum, fall_tom_datum), by=lop_nr in your code.
  DT[, spell_id := rleid(lop_nr, fall_from_datum, fall_tom_datum)]
  return(DT)
}

# 05. GENERIC PERSON-YEAR SUMMARY --------------------------------------------
# Process one calendar year at a time: avoids a huge expanded all-years table.
# If observed_only=TRUE, clip 2021 to each person's last observable day.
# Original recorded totals are prorated using the ORIGINAL del interval.
make_fk_person_year <- function(DT, prefix, selected_years = NULL, observed_only = FALSE) {
  valid <- DT[!is.na(del_from_datum) & !is.na(del_tom_datum) &
              del_from_datum <= del_tom_datum & !is.na(fall_from_datum) &
              !is.na(fall_tom_datum) & fall_from_datum <= fall_tom_datum,
              .(lop_nr, spell_id, del_from_datum, del_tom_datum, omfattning,
                del_dagar_brutto, del_dagar_netto)]
  if (is.null(selected_years)) {
    if (!nrow(valid)) stop("No valid intervals for ", prefix)
    selected_years <- seq.int(lubridate::year(min(valid$del_from_datum)),
                              lubridate::year(max(valid$del_tom_datum)))
  }
  result <- vector("list", length(selected_years))
  for (i in seq_along(selected_years)) {
    yr <- selected_years[i]
    year_start <- as.IDate(sprintf("%d-01-01", yr))
    year_end <- as.IDate(sprintf("%d-12-31", yr))
    annual <- valid[del_from_datum <= year_end & del_tom_datum >= year_start]
    annual[, `:=`(overlap_start = pmax(del_from_datum, year_start),
                  overlap_end = pmin(del_tom_datum, year_end))]
    if (observed_only && yr == 2021L) {
      annual[cohort, on = "lop_nr", overlap_end := pmin(overlap_end, i.last_observed_date)]
      annual <- annual[overlap_start <= overlap_end]
    }
    # No person-years are created if no interval is observed in this year.
    if (!nrow(annual)) next
    annual[, brutto_days_year := as.integer(overlap_end - overlap_start) + 1L]
    annual[, `:=`(netto_days_year = brutto_days_year * omfattning,
                  year_share = brutto_days_year / (as.integer(del_tom_datum - del_from_datum) + 1L))]
    annual[, `:=`(brutto_recorded_alloc = del_dagar_brutto * year_share,
                  netto_recorded_alloc = del_dagar_netto * year_share)]
    # Unique covered calendar days: subtract days already covered by any
    # previous interval in this person-year. Nested intervals are handled.
    setorder(annual, lop_nr, overlap_start, overlap_end)
    annual[, previous_end := shift(cummax(as.integer(overlap_end))), by = lop_nr]
    annual[, unique_days := pmax(0L, as.integer(overlap_end) -
      pmax(as.integer(overlap_start), previous_end + 1L, na.rm = TRUE) + 1L)]
    annual[, overlaps := !is.na(previous_end) & as.integer(overlap_start) <= previous_end]
    # sum() without na.rm deliberately preserves unknown net/recorded totals.
    py <- annual[, .(yes = 1L, n_spells = uniqueN(spell_id), n_records = .N,
      # Scalar summaries: one row per lop_nr/year, not one row per subperiod.
      # Earliest and latest covered date do not imply continuous coverage.
      overlap_start = as.IDate(min(overlap_start)),
      overlap_end = as.IDate(max(overlap_end)),
      # Your original summed calendar-day share, which can exceed one.
      # This uses the full calendar year, even when 2021 intervals are clipped.
      year_proportion = sum(brutto_days_year) / (as.integer(year_end - year_start) + 1L),
      brutto_days = sum(brutto_days_year), unique_gross_days = sum(unique_days),
      netto_days = sum(netto_days_year), missing_extent = as.integer(anyNA(omfattning)),
      overlap_flag = as.integer(any(overlaps)),
      brutto_recorded_alloc = sum(brutto_recorded_alloc),
      netto_recorded_alloc = sum(netto_recorded_alloc)), by = lop_nr]
    py[, year := as.integer(yr)]
    result[[i]] <- py
    message(prefix, " ", yr, ": ", format(nrow(py), big.mark = ","), " person-years")
  }
  person_year <- rbindlist(result, use.names = TRUE)
  # Typed empty table if none of the requested years contains a valid interval.
  if (!ncol(person_year)) {
    person_year <- data.table(lop_nr = DT$lop_nr[0L], year = integer(),
      yes = integer(), n_spells = integer(), n_records = integer(),
      overlap_start = as.IDate(character()), overlap_end = as.IDate(character()),
      year_proportion = numeric(), brutto_days = integer(), unique_gross_days = integer(),
      netto_days = numeric(), missing_extent = integer(), overlap_flag = integer(),
      brutto_recorded_alloc = numeric(), netto_recorded_alloc = numeric())
  }
  value_cols <- setdiff(names(person_year), c("lop_nr", "year"))
  setnames(person_year, value_cols, paste0(prefix, "_", value_cols))
  setcolorder(person_year, c("lop_nr", "year", paste0(prefix, "_", value_cols)))
  setorder(person_year, lop_nr, year)
  person_year
}

# 06. SICKNESS ABSENCE: ANNUAL DATA + OFFICIAL SPELLS -------------------------
# Use the explicit SA list and convert its additional date outside the generic
# function, exactly as agreed earlier.
fk_sjp <- extract_fk_spells(path_fk_sjp, sa_vars, baseline_ids, sa_benefit_codes)
fk_sjp[, fall_from_datum2 := as.IDate(fall_from_datum2)]
if (save_delfall) {
  write_midas_parquet(fk_sjp, file.path(output_dir, "fk_sa.parquet"))
}
# All dates in the history are retained. The adjusted start is descriptive.
if (rebuild_history) {
  sa_person_year <- make_fk_person_year(fk_sjp, "sa")
  # Preserve your original calendar-year descriptive counts.
  sa_counts <- sa_person_year[year %in% years, .(n_sa = .N), by = year]
  write_midas_parquet(sa_person_year, file.path(output_dir, "fk_sa_person_year_all.parquet"), compression = "zstd")
  rm(sa_person_year); gc(verbose = FALSE)
}
sa_short <- make_fk_person_year(fk_sjp, "sa", years, observed_only = TRUE)
# Spell durations from official fall dates, not a sum of subperiods.
sa_spells <- unique(fk_sjp[, .(lop_nr, spell_id, fall_from_datum, fall_tom_datum)])
sa_spells[, spell_days := as.integer(fall_tom_datum - fall_from_datum) + 1L]
# Earliest valid adjusted date per spell, retaining missing when unavailable.
adjusted <- fk_sjp[!is.na(fall_from_datum2), .(fall_from_datum2 = min(fall_from_datum2)), by = spell_id]
sa_spells[, fall_from_datum2 := as.IDate(NA_character_)]
adjusted[, fall_from_datum2 := as.IDate(fall_from_datum2)]
sa_spells[adjusted, on = "spell_id", fall_from_datum2 := i.fall_from_datum2]
rm(adjusted)
# Use earliest recorded non-empty diagnosis in the case, and its subperiod
# date. An index diagnosis recorded after eligibility is not used.
sa_spells[, `:=`(diagnosis_code = NA_character_, diagnosis_date = as.IDate(NA_character_))]
if (!is.na(sa_diagnosis_var) && sa_diagnosis_var %in% names(fk_sjp)) {
  dx <- fk_sjp[!is.na(del_from_datum), .(spell_id, diagnosis_date = del_from_datum,
       diagnosis_code = toupper(trimws(as.character(get(sa_diagnosis_var)))))]
  dx <- dx[!is.na(diagnosis_code) & grepl("^[A-Z][0-9]{2}", diagnosis_code)]
  setorder(dx, spell_id, diagnosis_date)
  dx <- unique(dx, by = "spell_id")
  sa_spells[dx, on = "spell_id", `:=`(diagnosis_code = i.diagnosis_code, diagnosis_date = i.diagnosis_date)]
  rm(dx)
} else {
  message("No usable SA diagnosis field; diagnosis groups will be Unknown.")
}
sa_spells[, diagnosis_group := fcase(
  is.na(diagnosis_code), "Unknown", substr(diagnosis_code, 1L, 3L) %in% cmd_prefix, "CMD",
  grepl("^M[0-9]{2}", diagnosis_code), "MSD", default = "Other")]
# Unknown/reversed fall boundaries make an all-cause recurrence history uncertain.
sa_uncertain <- unique(sa_spells[is.na(spell_days) | spell_days <= 0L, .(lop_nr)])
# Subperiod rows with invalid dates are not used in annual totals.
sa_bad_days <- unique(fk_sjp[is.na(del_from_datum) | is.na(del_tom_datum) |
  del_from_datum > del_tom_datum | is.na(fall_from_datum) | is.na(fall_tom_datum) |
  fall_from_datum > fall_tom_datum, .(lop_nr)])
sa_spells[cohort, on = "lop_nr", `:=`(sex = i.sex, last_observed_date = i.last_observed_date)]
write_midas_parquet(sa_spells, file.path(output_dir, "fk_sa_spells_all.parquet"), compression = "zstd")
rm(fk_sjp); gc(verbose = FALSE)

# 07. DISABILITY PENSION: SAME ANNUAL FUNCTION + CASE DURATIONS ---------------
fk_dp <- extract_fk_spells(path_fk_dp, dp_vars, baseline_ids, dp_benefit_codes)
if (save_delfall) {
  write_midas_parquet(fk_dp, file.path(output_dir, "fk_dp.parquet"))
}
if (rebuild_history) {
  dp_person_year <- make_fk_person_year(fk_dp, "dp")
  dp_counts <- dp_person_year[year %in% years, .(n_dp = .N), by = year]
  write_midas_parquet(dp_person_year, file.path(output_dir, "fk_dp_person_year_all.parquet"), compression = "zstd")
  rm(dp_person_year); gc(verbose = FALSE)
}
dp_short <- make_fk_person_year(fk_dp, "dp", years, observed_only = TRUE)
dp_spells <- unique(fk_dp[, .(lop_nr, spell_id, fall_from_datum, fall_tom_datum)])
dp_spells[, spell_days := as.integer(fall_tom_datum - fall_from_datum) + 1L]
dp_bad_days <- unique(fk_dp[is.na(del_from_datum) | is.na(del_tom_datum) |
  del_from_datum > del_tom_datum | is.na(fall_from_datum) | is.na(fall_tom_datum) |
  fall_from_datum > fall_tom_datum, .(lop_nr)])
dp_spells[cohort, on = "lop_nr", `:=`(sex = i.sex, last_observed_date = i.last_observed_date)]
write_midas_parquet(dp_spells, file.path(output_dir, "fk_dp_spells_all.parquet"), compression = "zstd")
rm(fk_dp); gc(verbose = FALSE)

# 08. ANNUAL STATUS: SAME FIXED COHORT, ZERO BENEFIT YEARS INCLUDED ------------
# Replicate your original preliminary table using the full calendar years.
# This is intentionally separate from the observed 2021 results below.
if (rebuild_history) {
  preliminary <- data.table(year = years, n_sa = 0L, n_dp = 0L)
  preliminary[sa_counts, on = "year", n_sa := i.n_sa]
  preliminary[dp_counts, on = "year", n_dp := i.n_dp]
  preliminary[, `:=`(
    denominator_rtb2020 = N_BASELINE,
    pct_sa_of_rtb2020 = round(100 * n_sa / N_BASELINE, 2),
    pct_dp_of_rtb2020 = round(100 * n_dp / N_BASELINE, 2)
  )]
  print(preliminary)
  fwrite(preliminary, file.path(output_dir, "preliminary_benefits_2019_2021.csv"))
}

# 2019/2020 are retrospective calendar summaries, not verified residence time.
# 2021 uses days actually observable. Work ability is not measured by remainder.
cohort_year <- CJ(lop_nr = baseline_ids$lop_nr, year = years, unique = TRUE)
cohort_year[, days_in_year := as.integer(as.IDate(sprintf("%d-12-31", year[1L])) -
  as.IDate(sprintf("%d-01-01", year[1L]))) + 1L, by = year]
# Person-year denominator: full calendar years for retrospective history,
# actual observable time in 2021. Reuse the master cohort calculation.
cohort_year[, annual_observation_days := days_in_year]
cohort_year[cohort, on = "lop_nr", `:=`(sex = i.sex, age_2020 = i.age_2020)]
observation_2021 <- cohort[, .(lop_nr, year = 2021L, observation_days)]
cohort_year[observation_2021, on = .(lop_nr, year),
            annual_observation_days := i.observation_days]
rm(observation_2021)
# Initialize each metric to zero for unmatched rows, then update matches.
# Matched NA amounts are retained; do not use blanket NA-to-zero replacement.
for (prefix in c("sa", "dp")) {
  PY <- if (prefix == "sa") sa_short else dp_short
  cols <- setdiff(names(PY), c("lop_nr", "year"))
  stopifnot(!anyDuplicated(PY, by = c("lop_nr", "year")))
  for (v in cols) {
    # No interval means zero days/counts, but never a date of 1970-01-01.
    if (inherits(PY[[v]], "Date")) {
      set(cohort_year, j = v, value = as.IDate(NA_character_))
    } else {
      set(cohort_year, j = v, value = if (is.integer(PY[[v]])) 0L else 0)
    }
  }
  cohort_year[PY, on = .(lop_nr, year), (cols) := mget(paste0("i.", cols))]
}
rm(sa_short, dp_short, PY); gc(verbose = FALSE)
# Conservative uncertainty flag: invalid source intervals cannot be assigned
# to a specific year with confidence. Keep the affected people flagged in all
# selected years, and do not infer a zero benefit status or complete net share.
cohort_year[, `:=`(sa_invalid_history = 0L, dp_invalid_history = 0L)]
cohort_year[sa_bad_days, on = "lop_nr", sa_invalid_history := 1L]
cohort_year[dp_bad_days, on = "lop_nr", dp_invalid_history := 1L]
cohort_year[, `:=`(
  prop_sa_brutto = fifelse(annual_observation_days > 0L & sa_invalid_history == 0L, sa_unique_gross_days / annual_observation_days, NA_real_),
  prop_dp_brutto = fifelse(annual_observation_days > 0L & dp_invalid_history == 0L, dp_unique_gross_days / annual_observation_days, NA_real_),
  prop_sa_netto = fifelse(annual_observation_days > 0L & sa_invalid_history == 0L & sa_overlap_flag == 0L,
                         sa_netto_days / annual_observation_days, NA_real_),
  prop_dp_netto = fifelse(annual_observation_days > 0L & dp_invalid_history == 0L & dp_overlap_flag == 0L,
                         dp_netto_days / annual_observation_days, NA_real_))]
cohort_year[, prop_sa_dp := prop_sa_netto + prop_dp_netto]
cohort_year[, prop_remaining := fifelse(between(prop_sa_dp, 0, 1), 1 - prop_sa_dp, NA_real_)]
cohort_year[, status_fk := fcase(
  annual_observation_days <= 0L | sa_invalid_history == 1L | dp_invalid_history == 1L, NA_integer_,
  sa_yes == 0L & dp_yes == 0L, 0L, sa_yes == 1L & dp_yes == 0L, 1L,
  sa_yes == 0L & dp_yes == 1L, 2L, sa_yes == 1L & dp_yes == 1L, 3L,
  default = NA_integer_)]
cohort_year[, status_fk_label := factor(status_fk, levels = 0:3,
  labels = c("Neither SA nor DP", "SA only", "DP only", "Both SA and DP"))]
write_midas_parquet(cohort_year, file.path(output_dir, "cohort2020_annual_FK_status.parquet"), compression = "zstd")
rm(cohort_year); gc(verbose = FALSE)

# 09. RTW: ALL-CAUSE COVERAGE AND FIRST QUALIFYING LONG SA --------------------
# Official fall IDs remain intact. Merge overlapping or immediately adjacent
# ALL-CAUSE cases only for locating the first uncovered day and recurrence.
# This avoids false RTW if a second case already covers the same time.
valid_sa <- sa_spells[!is.na(spell_days) & spell_days > 0L]
setorder(valid_sa, lop_nr, fall_from_datum, fall_tom_datum)
valid_sa[, previous_end := shift(cummax(as.integer(fall_tom_datum))), by = lop_nr]
valid_sa[, new_coverage := is.na(previous_end) | as.integer(fall_from_datum) > previous_end + 1L]
valid_sa[, coverage_id := cumsum(new_coverage), by = lop_nr]
coverage <- valid_sa[, .(coverage_start = min(fall_from_datum),
                        coverage_end = max(fall_tom_datum)), by = .(lop_nr, coverage_id)]
setorder(coverage, lop_nr, coverage_start)
coverage[, next_sa_start := shift(coverage_start, type = "lead"), by = lop_nr]
valid_sa[coverage, on = .(lop_nr, coverage_id), `:=`(
  coverage_end = i.coverage_end, next_sa_start = i.next_sa_start)]
rm(coverage)
# Eligibility begins on Jan 1 for prevalent long SA, or day 60 for incident SA.
# Include only cases still active on that eligibility date and observable then.
rtw_spells <- valid_sa[spell_days >= long_sa_days & fall_from_datum <= fu_end & fall_tom_datum >= fu_start]
rm(valid_sa, sa_spells)
rtw_spells[, index_date := as.IDate(pmax(fu_start, fall_from_datum + long_sa_days - 1L))]
join_cols <- c("sex", "age_2020", "last_observed_date", "observation_days", "death_date",
  "first_emigration_date", "followup_end_reason", "employed_bl", "employed_fu", "work_income_bl", "work_income_fu",
  "raks_huvudanknytning_bl", "raks_huvudanknytning_fu", "raks_andel_forvink_bl", "raks_andel_forvink_fu")
rtw_spells[cohort, on = "lop_nr", (join_cols) := mget(paste0("i.", join_cols))]
rtw_spells <- rtw_spells[index_date <= fall_tom_datum & index_date <= last_observed_date]
rtw_spells[is.na(diagnosis_date) | diagnosis_date > index_date, diagnosis_group := "Unknown"]
rtw_spells[, uncertain_sa_history := 0L]
rtw_spells[sa_uncertain, on = "lop_nr", uncertain_sa_history := 1L]
# First uncovered day after the entire all-cause covered period.
rtw_spells[, potential_rtw_date := coverage_end + 1L]
rtw_spells[, rtw := fcase(
  uncertain_sa_history == 1L, NA_integer_,
  potential_rtw_date <= last_observed_date, 1L,
  last_observed_date == fu_end, 0L,
  default = NA_integer_)]
rtw_spells[, rtw_date := fifelse(rtw == 1L, potential_rtw_date, as.IDate(NA_character_), na = as.IDate(NA_character_))]
rtw_spells[, sa_free_days := as.integer(pmin(next_sa_start - 1L, last_observed_date, na.rm = TRUE) - rtw_date) + 1L]
# Three calendar months: the final required day is the anniversary minus one.
rtw_spells[, srtw_due_date := as.IDate(as.Date(rtw_date) %m+% months(srtw_months)) - 1L]
rtw_spells[, srtw_3m := fcase(
  rtw == 0L, 0L,
  rtw == 1L & !is.na(next_sa_start) & next_sa_start <= srtw_due_date & next_sa_start <= last_observed_date, 0L,
  rtw == 1L & last_observed_date >= srtw_due_date, 1L,
  default = NA_integer_)]
rtw_spells[, srtw_date := fifelse(srtw_3m == 1L, srtw_due_date, as.IDate(NA_character_), na = as.IDate(NA_character_))]
rtw_spells[, days_to_rtw := as.integer(rtw_date - index_date)]
rtw_spells[, index_type := fifelse(index_date == fu_start, "Eligible at follow-up start", "Eligible during follow-up")]
# DP overlapping the RTW date is a case-based marker, not 100% DP or proof of
# non-employment. Use a non-equi join with a unique list of return dates.
rtw_spells[, dp_at_rtw := NA_integer_]
rtw_spells[rtw == 1L, dp_at_rtw := 0L]
rtw_dates <- unique(rtw_spells[rtw == 1L, .(lop_nr, rtw_date)])
setDT(dp_spells)
dp_valid <- dp_spells[!is.na(spell_days) & spell_days > 0L]
# which=TRUE on an interval join returns matching rows in x; instead return
# i dates explicitly and deduplicate to keep the update join one-to-one.
if (nrow(rtw_dates) && nrow(dp_valid)) {
  dp_hits <- unique(dp_valid[rtw_dates,
    on = .(lop_nr, fall_from_datum <= rtw_date, fall_tom_datum >= rtw_date),
    nomatch = NULL, allow.cartesian = TRUE, .(lop_nr = i.lop_nr, rtw_date = i.rtw_date)])
  rtw_spells[dp_hits, on = .(lop_nr, rtw_date), dp_at_rtw := 1L]
  rm(dp_hits)
}
# Do not assert no DP when the person's interval history is incomplete.
rtw_spells[dp_bad_days, on = "lop_nr", dp_at_rtw := fifelse(dp_at_rtw == 0L, NA_integer_, dp_at_rtw)]
rm(dp_valid, dp_spells, rtw_dates)
setorder(rtw_spells, lop_nr, index_date, fall_from_datum, spell_id)
write_midas_parquet(rtw_spells, file.path(output_dir, "rtw_spells_2021.parquet"), compression = "zstd")
# Two clearly separate analysis populations: do not pool these index files.
# All-cause: first eligible long SA case per person.
rtw_index <- unique(rtw_spells, by = "lop_nr")
write_midas_parquet(rtw_index, file.path(output_dir, "rtw_index_2021.parquet"), compression = "zstd")
# Target: first eligible MSD/CMD case per person (preliminary diagnosis codes).
rtw_target <- unique(rtw_spells[diagnosis_group %in% c("MSD", "CMD")], by = "lop_nr")
write_midas_parquet(rtw_target, file.path(output_dir, "rtw_index_msd_cmd_2021.parquet"), compression = "zstd")

# 10. SAVE SMALL RUN SUMMARY --------------------------------------------------
# Report uses these metadata to explain the definitions, not assumed counts.
run_info <- data.table(
  cohort_n = N_BASELINE, minimum_age = minimum_age, long_sa_days = long_sa_days,
  srtw_months = srtw_months, fu_start = as.character(fu_start), fu_end = as.character(fu_end),
  sa_diagnosis_var = sa_diagnosis_var, cmd_prefix = paste(cmd_prefix, collapse = ", "),
  sa_benefit_codes = if (is.null(sa_benefit_codes)) "All supplied codes" else paste(sa_benefit_codes, collapse = ", "),
  dp_benefit_codes = if (is.null(dp_benefit_codes)) "All supplied codes" else paste(dp_benefit_codes, collapse = ", "),
  sa_invalid_people = nrow(sa_bad_days), dp_invalid_people = nrow(dp_bad_days),
  sa_uncertain_people = nrow(sa_uncertain), n_index_all = nrow(rtw_index),
  n_index_target = nrow(rtw_target), rebuilt_history = rebuild_history,
  removed_identical_delfall = remove_identical_delfall, saved_delfall = save_delfall,
  run_date = as.character(Sys.time()))
fwrite(run_info, file.path(output_dir, "midas_run_info.csv"))
message("MiDAS processing complete: ", output_dir)
# No 14/9-state classification here. That belongs to a later R script.
# Never commit Parquet, RDS, or rendered confidential results to Git.
