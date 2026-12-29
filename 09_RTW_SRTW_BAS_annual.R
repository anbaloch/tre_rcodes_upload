# ============================================================================
# 09_RTW_SRTW_BAS_annual.R | raks_2020_2021_status_quarto/R/
# Run AFTER completed Sections 01-08. Does NOT rebuild or overwrite them.
# All-cause, first eligible long SA spell per person; annual SCB evidence only.
# SA/DP-free outcomes refer to recorded CASE coverage, not exact paid days.
# Keep data and results in the secure environment.
# ============================================================================
library(arrow)
library(data.table)
library(lubridate)
options(arrow.unsafe_metadata = FALSE)

# 01. Paths and study definitions --------------------------------------------
parquet_base <- Sys.getenv("PARQUET_BASE", unset = "/safe/data/ANDRA_PROJEKT/20260818_anb/data_parquet")
cohort_dir <- file.path(parquet_base, "derived_2020_cohort")
cohort_file <- Sys.getenv("MIDAS_COHORT_FILE", unset = file.path(cohort_dir, "cohort2020_death_migration_lisa.parquet"))
output_dir <- Sys.getenv("MIDAS_OUTPUT_DIR", unset = file.path(cohort_dir, "midas"))
new_dir <- file.path(output_dir, "rtw_bas_annual")
dir.create(new_dir, recursive = TRUE, showWarnings = FALSE)
path_lisa_base <- file.path(parquet_base, "SCB/LISA/lisa-2020.parquet")
path_lisa_fu <- file.path(parquet_base, "SCB/LISA/lisa-2021.parquet")
fu_start <- as.IDate("2021-01-01")
fu_end <- as.IDate("2021-12-31")
nov_start <- as.IDate("2021-11-01")
nov_end <- as.IDate("2021-11-30")
long_sa_days <- 60L
srtw_months <- 3L

read_dt <- function(path, cols) {
  DT <- arrow::read_parquet(path, col_select = tidyselect::all_of(cols))
  setDT(DT); setkey(DT, NULL); setindex(DT, NULL)
  DT
}
write_dt <- function(DT, path) {
  setDF(DT); on.exit(setDT(DT), add = TRUE)
  arrow::write_parquet(DT, path, compression = "zstd")
  invisible(path)
}

# 02. Fixed cohort: authoritative follow-up, no recalculation -----------------
cohort <- read_dt(cohort_file, c("lop_nr", "sex", "age_2020", "death_date",
  "first_emigration_date", "last_observed_date", "observation_days"))
stopifnot(!anyNA(cohort$lop_nr), !anyDuplicated(cohort$lop_nr))
cohort[, `:=`(death_date = as.IDate(death_date),
              first_emigration_date = as.IDate(first_emigration_date),
              last_observed_date = as.IDate(last_observed_date))]
stopifnot(!anyNA(cohort$last_observed_date), !anyNA(cohort$observation_days),
          all(cohort$last_observed_date <= fu_end),
          all(cohort$observation_days == as.integer(cohort$last_observed_date - fu_start) + 1L),
          all(cohort$observation_days >= 0L))
cohort[, followup_end_reason := fcase(
  !is.na(death_date) & !is.na(first_emigration_date) & death_date == first_emigration_date, "Death and emigration (same day)",
  !is.na(death_date) & (is.na(first_emigration_date) | death_date < first_emigration_date), "Death",
  !is.na(first_emigration_date), "Emigration", default = "Administrative end")]
setkey(cohort, lop_nr)

# 03. Annual SCB variables confirmed in the supplied 2020/2021 catalogue ------
# Read a narrow extract from each original annual file; no full cohort rebuild.
# This also retrieves variables not selected in your existing cohort.
# Exclude ALL records for repeated lop_nr, as in your latest LISA procedure.
lisa_vars <- c("lop_nr", "bas", "syss_stat19", "huv_ink_kalla", "arb_ink_niva",
  "ink_kalla1_forv", "andel_ink_kalla1_forv", "raks_forvink", "raks_andel_forvink",
  "raks_huv_ink_kalla", "raks_huvudanknytning", "raks_sum_man", "raks_etabl_grad",
  "raks_etabl_grans", "raks_sjuk_ink", "raks_for_tid_ink", "raks_arblos_ink",
  "raks_ald_pens_ink", "raks_stud_ink", "raks_vard_ink", "raks_utb_bidr_ink",
  "a_los_dag", "stud", "ald_pens", "for_tid", "yrk_stalln")
bas_codes <- c(1L, 2L, 3L, 4L, 5L, 9L)
bas_labels <- c("Sysselsatt", "Arbetslos", "Studerande", "Pensionar", "Sjuk", "Ovrig")
# Unicode escapes keep Swedish labels portable across Windows/Linux.
bas_labels[c(2,4,6)] <- c("Arbetsl\u00f6s", "Pension\u00e4r", "\u00d6vrig")
for (suffix in c("_bl", "_fu")) {
  path <- if (suffix == "_bl") path_lisa_base else path_lisa_fu
  L <- read_dt(path, lisa_vars)
  L <- L[lop_nr %in% cohort$lop_nr]
  dup <- unique(L$lop_nr[duplicated(L$lop_nr)])
  if (length(dup)) L <- L[!lop_nr %in% dup]
  message("LISA ", suffix, ": excluded repeated IDs = ", length(dup))
  # BAS is stored as a string in the catalogue. Preserve the original value.
  L[, bas_code := suppressWarnings(as.integer(trimws(as.character(bas))))]
  L[, bas_state6 := factor(bas_code, levels = bas_codes, labels = bas_labels)]
  L[, bas_employed := fcase(bas_code == 1L, 1L,
      bas_code %in% bas_codes[-1L], 0L, default = NA_integer_)]
  L[, syss_employed := fcase(syss_stat19 %in% c("1", "7", "8"), 1L,
      syss_stat19 %in% c("5", "6"), 0L, default = NA_integer_)]
  L[, `:=`(positive_raks_earnings = as.integer(raks_forvink > 0),
           positive_bas_work_income = as.integer(ink_kalla1_forv > 0),
           main_income_work = fcase(huv_ink_kalla == "1", 1L,
             huv_ink_kalla %in% c(as.character(2:8), "99"), 0L, default = NA_integer_))]
  old <- setdiff(names(L), "lop_nr")
  setnames(L, old, paste0(old, suffix))
  cols <- setdiff(names(L), "lop_nr")
  cohort[L, on = "lop_nr", (cols) := mget(paste0("i.", cols))]
  rm(L, dup); gc(verbose = FALSE)
}
# Keep the delivered BAS state, and distinguish the resident follow-up analysis.
# Do NOT replace missing status, child code 8 or out-of-scope codes with Ovrig.
cohort[, full_november_observed := as.integer(last_observed_date >= nov_end)]
cohort[, bas_state6_fu_observed := bas_state6_fu]
cohort[full_november_observed == 0L, bas_state6_fu_observed := NA]
# One row per fixed RTB person, including both years' states and income variables.
write_dt(cohort, file.path(new_dir, "cohort2020_BAS_states.parquet"))
# Count missing/unclassified separately; denominators are the fixed cohort.
bas_counts <- rbindlist(list(
  cohort[, .(N = .N), by = .(sex, state = as.character(bas_state6_bl))][, year := 2020L],
  cohort[, .(N = .N), by = .(sex, state = as.character(bas_state6_fu_observed))][, year := 2021L]
))
bas_counts[, percent := 100 * N / sum(N), by = .(year, sex)]
fwrite(bas_counts, file.path(new_dir, "bas_state6_counts.csv"))
# Observed November 2021 only for this transition table; retain missing state.
bas_transitions <- cohort[full_november_observed == 1L,
  .(N = .N), by = .(sex, state_bl = bas_state6_bl, state_fu = bas_state6_fu)]
fwrite(bas_transitions, file.path(new_dir, "bas_state6_transitions.csv"))
# BAS vs RAMS/SYSS comparison, not a reconstruction of BAS from income.
fwrite(cohort[, .N, by = .(bas_code_fu, syss_stat19_fu)],
       file.path(new_dir, "bas_syss_comparison_2021.csv"))

# 04. Read completed Section 08; no annual re-aggregation ---------------------
annual_cols <- c("lop_nr", "year", "sa_yes", "dp_yes", "sa_invalid_history", "dp_invalid_history",
  "sa_missing_extent", "dp_missing_extent", "sa_unique_gross_days", "dp_unique_gross_days",
  "sa_netto_days", "dp_netto_days", "sa_brutto_recorded_alloc", "dp_brutto_recorded_alloc",
  "sa_netto_recorded_alloc", "dp_netto_recorded_alloc", "prop_sa_brutto", "prop_dp_brutto",
  "prop_sa_netto", "prop_dp_netto", "prop_sa_dp", "prop_remaining", "status_fk")
annual_fk <- read_dt(file.path(output_dir, "cohort2020_annual_FK_status.parquet"), annual_cols)
# Existing interval coverage flags are not synonymous with positive payments.
qc <- annual_fk[, .(N = .N,
  sa_interval_people = sum(sa_yes == 1L, na.rm = TRUE),
  sa_zero_compensation = sum(sa_yes == 1L & sa_brutto_recorded_alloc == 0, na.rm = TRUE),
  sa_unknown_compensation = sum(sa_yes == 1L & is.na(sa_brutto_recorded_alloc), na.rm = TRUE),
  dp_interval_people = sum(dp_yes == 1L, na.rm = TRUE),
  dp_zero_compensation = sum(dp_yes == 1L & dp_brutto_recorded_alloc == 0, na.rm = TRUE),
  dp_unknown_compensation = sum(dp_yes == 1L & is.na(dp_brutto_recorded_alloc), na.rm = TRUE)), by = year]
fwrite(qc, file.path(new_dir, "annual_compensation_qc.csv"))
extent_summary <- rbindlist(list(
  annual_fk[sa_yes == 1L, .(N = .N, mean_coverage_days = mean(sa_unique_gross_days, na.rm = TRUE),
    median_coverage_days = as.numeric(median(sa_unique_gross_days, na.rm = TRUE)),
    missing_net = sum(is.na(sa_netto_days))), by = .(year, missing_extent = sa_missing_extent)][, benefit := "SA"],
  annual_fk[dp_yes == 1L, .(N = .N, mean_coverage_days = mean(dp_unique_gross_days, na.rm = TRUE),
    median_coverage_days = as.numeric(median(dp_unique_gross_days, na.rm = TRUE)),
    missing_net = sum(is.na(dp_netto_days))), by = .(year, missing_extent = dp_missing_extent)][, benefit := "DP"]
))
fwrite(extent_summary, file.path(new_dir, "annual_missing_extent.csv"))
annual_2021 <- annual_fk[year == 2021L]
rm(annual_fk); gc(verbose = FALSE)
stopifnot(!anyDuplicated(annual_2021$lop_nr))
annual_2021[, `:=`(
  sa_positive_alloc = fcase(sa_brutto_recorded_alloc > 0, 1L,
    sa_brutto_recorded_alloc == 0 & sa_invalid_history == 0L, 0L, default = NA_integer_),
  dp_positive_alloc = fcase(dp_brutto_recorded_alloc > 0, 1L,
    dp_brutto_recorded_alloc == 0 & dp_invalid_history == 0L, 0L, default = NA_integer_))]
# Positive prorated gross days are evidence, not exact dates of payments.

# 05. Existing official spell files, not raw delfall import -------------------
spell_cols <- c("lop_nr", "spell_id", "fall_from_datum", "fall_tom_datum", "spell_days")
sa_spells <- read_dt(file.path(output_dir, "fk_sa_spells_all.parquet"), c(spell_cols, "fall_from_datum2"))
dp_spells <- read_dt(file.path(output_dir, "fk_dp_spells_all.parquet"), spell_cols)
sa_spells[, `:=`(fall_from_datum = as.IDate(fall_from_datum), fall_tom_datum = as.IDate(fall_tom_datum),
                 fall_from_datum2 = as.IDate(fall_from_datum2))]
dp_spells[, `:=`(fall_from_datum = as.IDate(fall_from_datum), fall_tom_datum = as.IDate(fall_tom_datum))]
stopifnot(!anyDuplicated(sa_spells, by = c("lop_nr", "spell_id")),
          !anyDuplicated(dp_spells, by = c("lop_nr", "spell_id")))
# A missing or reversed official case boundary can make recurrence uncertain.
sa_uncertain <- unique(sa_spells[is.na(spell_days) | spell_days <= 0L, .(lop_nr)])
# Keep all cases which could intersect 2021 (including future recurrence if present).
# Previous SA before 2021 is not needed for 2021 coverage if it ended before Jan 1.
valid_sa <- sa_spells[!is.na(spell_days) & spell_days > 0L & fall_tom_datum >= fu_start]
rm(sa_spells); gc(verbose = FALSE)
setorder(valid_sa, lop_nr, fall_from_datum, fall_tom_datum)
valid_sa[, previous_end := shift(cummax(as.integer(fall_tom_datum))), by = lop_nr]
valid_sa[, new_coverage := is.na(previous_end) | as.integer(fall_from_datum) > previous_end + 1L]
valid_sa[, coverage_id := cumsum(new_coverage), by = lop_nr]
coverage <- valid_sa[, .(coverage_start = as.IDate(min(fall_from_datum)),
  coverage_end = as.IDate(max(fall_tom_datum))), by = .(lop_nr, coverage_id)]
setorder(coverage, lop_nr, coverage_start)
coverage[, next_sa_start := shift(coverage_start, type = "lead"), by = lop_nr]
valid_sa[coverage, on = .(lop_nr, coverage_id), `:=`(coverage_end = i.coverage_end,
  next_sa_start = i.next_sa_start)]
# All-cause eligibility: day 60, or Jan 1 if already eligible on that date.
rtw_spells <- valid_sa[spell_days >= long_sa_days & fall_from_datum <= fu_end]
rm(valid_sa); gc(verbose = FALSE)
rtw_spells[, index_date := as.IDate(pmax(fu_start, fall_from_datum + long_sa_days - 1L))]
rtw_spells[cohort, on = "lop_nr", `:=`(last_observed_date = i.last_observed_date,
  sex = i.sex, age_2020 = i.age_2020, followup_end_reason = i.followup_end_reason)]
rtw_spells <- rtw_spells[index_date <= fall_tom_datum & index_date <= last_observed_date]
rtw_spells[, uncertain_sa_history := 0L]
rtw_spells[sa_uncertain, on = "lop_nr", uncertain_sa_history := 1L]
rtw_spells[, potential_rtw_date := coverage_end + 1L]
rtw_spells[, rtw := fcase(uncertain_sa_history == 1L, NA_integer_,
  potential_rtw_date <= last_observed_date, 1L,
  last_observed_date == fu_end, 0L, default = NA_integer_)]
rtw_spells[, rtw_date := as.IDate(NA_character_)]
rtw_spells[rtw == 1L, rtw_date := potential_rtw_date]
rtw_spells[, sa_free_days := as.integer(pmin(next_sa_start - 1L, last_observed_date, na.rm = TRUE) - rtw_date) + 1L]
rtw_spells[, srtw_due_date := as.IDate(as.Date(rtw_date) %m+% months(srtw_months)) - 1L]
rtw_spells[, srtw_3m := fcase(rtw == 0L, 0L,
  rtw == 1L & !is.na(next_sa_start) & next_sa_start <= srtw_due_date & next_sa_start <= last_observed_date, 0L,
  rtw == 1L & last_observed_date >= srtw_due_date, 1L, default = NA_integer_)]
rtw_spells[, srtw_date := as.IDate(NA_character_)]
rtw_spells[srtw_3m == 1L, srtw_date := srtw_due_date]
rtw_spells[, days_to_rtw := as.integer(rtw_date - index_date)]
rtw_spells[, index_type := fifelse(index_date == fu_start, "Eligible at follow-up start", "Eligible during follow-up")]
setorder(rtw_spells, lop_nr, index_date, fall_from_datum, spell_id)
write_dt(rtw_spells, file.path(new_dir, "rtw_spells_2021_allcause.parquet"))
# First eligible spell, NOT first successful spell. Keep censored individuals.
rtw_index <- unique(rtw_spells, by = "lop_nr")
rm(rtw_spells, sa_uncertain); gc(verbose = FALSE)
# Attach selected annual evidence to this smaller index population.
scb_cols <- setdiff(names(cohort), c("lop_nr", "sex", "age_2020", "last_observed_date", "followup_end_reason"))
rtw_index[cohort, on = "lop_nr", (scb_cols) := mget(paste0("i.", scb_cols))]
annual_attach <- setdiff(names(annual_2021), c("lop_nr", "year"))
rtw_index[annual_2021, on = "lop_nr", (annual_attach) := mget(paste0("i.", annual_attach))]
rm(annual_2021, cohort); gc(verbose = FALSE)

# 06. Post-SA cessation: union of recorded SA/DP cases, not net benefit extent --
# Use one window per person. Do not expand to person-days. Retain all future
# SA recurrences and DP spells touching the observable remainder of 2021.
rtw_index[, `:=`(post_rtw_days = as.integer(last_observed_date - rtw_date) + 1L,
  post_case_covered_days = NA_integer_, dp_at_rtw = NA_integer_, dp_during_3m = NA_integer_,
  november_case_overlap = NA_integer_)]
rtw_index[rtw == 1L, `:=`(post_case_covered_days = 0L, dp_at_rtw = 0L,
  dp_during_3m = 0L, november_case_overlap = 0L)]
windows <- rtw_index[rtw == 1L, .(lop_nr, window_start = rtw_date,
  window_end = last_observed_date, due = srtw_due_date)]
# Restrict large historical data BEFORE joining, preserve official case dates.
ids <- windows$lop_nr
intervals <- rbindlist(list(
  coverage[lop_nr %in% ids & coverage_start <= fu_end & coverage_end >= fu_start,
    .(lop_nr, start = coverage_start, end = coverage_end, type = "SA")],
  dp_spells[lop_nr %in% ids & !is.na(spell_days) & spell_days > 0L &
    fall_from_datum <= fu_end & fall_tom_datum >= fu_start,
    .(lop_nr, start = fall_from_datum, end = fall_tom_datum, type = "DP")]
))
rm(coverage, dp_spells, ids); gc(verbose = FALSE)
if (nrow(windows) && nrow(intervals)) {
  setkey(intervals, lop_nr, start, end)
  hits <- foverlaps(windows, intervals, by.x = c("lop_nr", "window_start", "window_end"),
    by.y = c("lop_nr", "start", "end"), type = "any", nomatch = NULL)
  if (nrow(hits)) {
    hits[, `:=`(a = as.integer(pmax(start, window_start)), b = as.integer(pmin(end, window_end)))]
    setorder(hits, lop_nr, a, b)
    hits[, previous_end := shift(cummax(b)), by = lop_nr]
    hits[, extra_days := pmax(0L, b - pmax(a, previous_end + 1L, na.rm = TRUE) + 1L)]
    post <- hits[, .(post_case_covered_days = as.integer(sum(extra_days)),
      dp_at_rtw = as.integer(any(type == "DP" & start <= window_start & end >= window_start)),
      dp_during_3m = as.integer(any(type == "DP" & a <= as.integer(due))),
      november_case_overlap = as.integer(any(a <= as.integer(nov_end) & b >= as.integer(nov_start)))), by = lop_nr]
    rtw_index[post, on = "lop_nr", `:=`(post_case_covered_days = i.post_case_covered_days,
      dp_at_rtw = i.dp_at_rtw, dp_during_3m = i.dp_during_3m, november_case_overlap = i.november_case_overlap)]
    rm(post)
  }
  rm(hits)
}
rm(intervals, windows); gc(verbose = FALSE)
# Invalid history flags are conservative and already exist in Section 08.
# Do not assert no coverage if records were invalid; retain positive overlap.
rtw_index[is.na(dp_invalid_history) | dp_invalid_history == 1L, `:=`(
  dp_at_rtw = fifelse(dp_at_rtw == 1L, 1L, NA_integer_),
  dp_during_3m = fifelse(dp_during_3m == 1L, 1L, NA_integer_))]
rtw_index[is.na(sa_invalid_history) | sa_invalid_history == 1L |
          is.na(dp_invalid_history) | dp_invalid_history == 1L,
          `:=`(post_case_covered_days = NA_integer_,
            november_case_overlap = fifelse(november_case_overlap == 1L, 1L, NA_integer_))]
rtw_index[, post_case_free_days := post_rtw_days - post_case_covered_days]
rtw_index[, prop_post_case_free := fifelse(post_rtw_days > 0L,
  post_case_free_days / post_rtw_days, NA_real_)]
# Distinguish initial cessation from the remainder of the observed year.
# Exact case coverage, not a measure of hours worked or net extent.
rtw_index[, post_year_class := fcase(
  rtw == 0L, "No observed SA cessation",
  is.na(prop_post_case_free), "Indeterminate post-cessation coverage",
  post_case_free_days == post_rtw_days, "No SA/DP cases through observed year-end",
  post_case_free_days == 0L, "SA/DP case coverage throughout remainder",
  default = "Some SA/DP case coverage after cessation")]
# Strict proxy = no recorded SA or DP CASE coverage, not proof of actual work.
rtw_index[, rtw_no_dp := fcase(rtw == 0L, 0L,
  rtw == 1L & dp_at_rtw == 1L, 0L,
  rtw == 1L & dp_at_rtw == 0L & sa_invalid_history == 0L, 1L, default = NA_integer_)]
rtw_index[, srtw_no_sa_dp := fcase(srtw_3m == 0L, 0L,
  rtw == 1L & dp_during_3m == 1L, 0L,
  srtw_3m == 1L & dp_during_3m == 0L & sa_invalid_history == 0L, 1L, default = NA_integer_)]

# 07. Annual employment evidence; no monthly records --------------------------
# RAKS earnings are the primary annual earnings measure. BAS work income is
# corroboration; ArbInkNiva includes transfers and is NOT a wage measure.
rtw_index[, employment_evidence := fcase(
  bas_employed_fu == 1L & positive_raks_earnings_fu == 1L & main_income_work_fu == 1L,
    "BAS employed, earnings, work main income",
  bas_employed_fu == 1L & positive_raks_earnings_fu == 1L, "BAS employed and earnings",
  positive_raks_earnings_fu == 1L, "Annual earnings only or discordant status",
  bas_employed_fu == 1L, "BAS employed without confirmed positive RAKS earnings",
  bas_employed_fu == 0L & positive_raks_earnings_fu == 0L, "Neither BAS employment nor positive RAKS earnings",
  default = "Indeterminate")]
# Annual evidence is not necessarily POST-SA evidence. November status may
# support the temporal order when the full month follows SA cessation.
rtw_index[, november_after_rtw := fcase(rtw == 1L & full_november_observed == 1L & rtw_date <= nov_start, 1L,
  rtw == 1L & full_november_observed == 1L & rtw_date > nov_start, 0L, default = NA_integer_)]
rtw_index[, november_inside_srtw := fcase(november_after_rtw == 1L & srtw_due_date >= nov_end, 1L,
  november_after_rtw == 1L & srtw_due_date < nov_end, 0L, default = NA_integer_)]
rtw_index[, november_employment_support := fcase(
  november_after_rtw == 1L & november_case_overlap == 0L & bas_employed_fu == 1L & positive_raks_earnings_fu == 1L, 1L,
  november_after_rtw == 1L & (november_case_overlap == 1L | bas_employed_fu == 0L | positive_raks_earnings_fu == 0L), 0L,
  default = NA_integer_)]
# Distinct descriptive classifications: do not present annual support as verified RTW.
rtw_index[, rtw_class := fcase(is.na(rtw), "Indeterminate SA cessation",
  rtw == 0L, "No SA cessation by administrative end",
  dp_at_rtw == 1L, "SA cessation with DP case",
  rtw_no_dp == 1L & bas_employed_fu == 1L & positive_raks_earnings_fu == 1L & full_november_observed == 1L,
    "SA/DP-free return proxy with annual employment evidence",
  rtw_no_dp == 1L & bas_employed_fu == 0L & full_november_observed == 1L,
    "SA/DP-free return proxy with non-employed BAS status",
  default = "SA cessation with unresolved employment or DP evidence")]
rtw_index[, srtw_class := fcase(is.na(srtw_no_sa_dp), "Indeterminate strict SRTW",
  srtw_no_sa_dp == 0L, "Strict SRTW not achieved at first cessation",
  srtw_no_sa_dp == 1L & november_inside_srtw == 1L & november_employment_support == 1L,
    "SA/DP-free SRTW with November employment support",
  srtw_no_sa_dp == 1L & bas_employed_fu == 1L & positive_raks_earnings_fu == 1L & full_november_observed == 1L,
    "SA/DP-free SRTW with annual employment evidence",
  default = "SA/DP-free SRTW without sufficient employment evidence")]
# SRTW = 3 calendar months from FIRST SA cessation. Later attempts not studied here.
# No diagnosis-based filtering; annual income shares kept on their original scale.

# 08. Save and describe -------------------------------------------------------
write_dt(rtw_index, file.path(new_dir, "rtw_index_2021_annual_evidence.parquet"))
rtw_summary <- rtw_index[, .(N = .N), by = .(sex, rtw_class)]
rtw_summary[, percent := 100 * N / sum(N), by = sex]
fwrite(rtw_summary, file.path(new_dir, "rtw_class_by_sex.csv"))
srtw_summary <- rtw_index[rtw == 1L, .(N = .N), by = .(sex, srtw_class)]
srtw_summary[, percent := 100 * N / sum(N), by = sex]
fwrite(srtw_summary, file.path(new_dir, "srtw_class_by_sex_conditional.csv"))
# Known and unknown outcomes explicitly counted. Percentages use all eligible people.
rtw_rates <- rtw_index[, .(N = .N,
  rtw_yes = sum(rtw == 1L, na.rm = TRUE), rtw_unknown = sum(is.na(rtw)),
  srtw_yes = sum(srtw_3m == 1L, na.rm = TRUE), srtw_unknown = sum(is.na(srtw_3m)),
  strict_rtw_yes = sum(rtw_no_dp == 1L, na.rm = TRUE), strict_rtw_unknown = sum(is.na(rtw_no_dp)),
  strict_srtw_yes = sum(srtw_no_sa_dp == 1L, na.rm = TRUE), strict_srtw_unknown = sum(is.na(srtw_no_sa_dp))), by = sex]
rtw_rates[, `:=`(pct_rtw_observed = 100 * rtw_yes / N, pct_srtw_observed = 100 * srtw_yes / N,
  pct_strict_rtw_observed = 100 * strict_rtw_yes / N, pct_strict_srtw_observed = 100 * strict_srtw_yes / N)]
fwrite(rtw_rates, file.path(new_dir, "rtw_rates_by_sex.csv"))
fwrite(rtw_index[, .N, by = .(sex, post_year_class, employment_evidence)],
       file.path(new_dir, "post_rtw_year_by_employment.csv"))
fwrite(rtw_index[, .N, by = .(sex, bas_state6_fu_observed, rtw, srtw_no_sa_dp)],
       file.path(new_dir, "rtw_by_BAS_state6.csv"))
print(qc); print(rtw_rates)
message("Finished. New outputs: ", new_dir)
# ============================================================================
