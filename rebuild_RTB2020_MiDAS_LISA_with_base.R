# ============================================================================
# REBUILD 2020 RTB COHORT + MiDAS PERSON-YEAR + LISA 2020/2021
# ============================================================================
# Purpose:
#   Part A. Define the fixed RTB 2020 cohort; link base, death and migration.
#   Part B. Use ONE extraction function and ONE annual summary function
#           for sickness absence (SJP) and disability pension (DP).
#           Keep the entire available MiDAS history for RTB 2020 persons.
#   Part C. Extract the same selected LISA variables for 2020 and 2021.
#   Finish with a small descriptive table for 2019-2021.
#
# Design decisions:
#   * Keep the 2020 cohort fixed: one row per lop_nr.
#   * Do NOT attempt the 14-state / 9-state classification in this script.
#   * The MiDAS result is SEPARATE: one row per lop_nr and calendar year
#     with a recorded benefit interval, not a joined wide cohort.
#   * fall_* dates identify the existing MiDAS continuous spell.
#   * del_* dates define the subperiods for allocating annual days.
#   * No 2019-2021 date restriction during MiDAS extraction.
#
# Run the program from top to bottom in a fresh R session.
# ============================================================================

# 01. PACKAGES ---------------------------------------------------------------
library(arrow)       # Lazy scanning and column selection from Parquet
library(dplyr)       # Arrow-compatible select(), distinct(), collect()
library(data.table)  # Fast in-memory joins, sorting and aggregation

# 02. PATHS ------------------------------------------------------------------
parquet_base <- "/safe/data/ANDRA_PROJEKT/20260818_anb/data_parquet"

path_base       <- file.path(parquet_base, "base/base.parquet")
path_rtb_base   <- file.path(parquet_base, "SCB/RTB/rtb-2020.parquet")
path_rtb_fu     <- file.path(parquet_base, "SCB/RTB/rtb-2021.parquet")
path_death      <- file.path(parquet_base, "death/death.parquet")
path_migration  <- file.path(parquet_base, "SCB/migration.parquet")
path_fk_sjp     <- file.path(parquet_base, "fk_dfall_sjp")
path_fk_dp      <- file.path(parquet_base, "fk_dfall_sa/fk_dfall_sa.parquet")
path_lisa_base  <- file.path(parquet_base, "SCB/LISA/lisa-2020.parquet")
path_lisa_fu    <- file.path(parquet_base, "SCB/LISA/lisa-2021.parquet")

output_dir <- file.path(parquet_base, "derived_2020_cohort")
dir.create(output_dir, recursive = TRUE, showWarnings = FALSE)

# 03. TWO SHORT CHECKS -------------------------------------------------------
# These are your previous helpers, reduced to their essentials.
check_unique_id <- function(DT, table_name = "dataset") {
  if (anyDuplicated(DT$lop_nr)) {
    stop(table_name, " has multiple rows per lop_nr. A person-level join is unsafe.")
  }
  message(table_name, ": ", format(nrow(DT), big.mark = ","), " unique persons")
  invisible(TRUE)
}

check_cohort_size <- function(DT, expected_n) {
  if (nrow(DT) != expected_n) stop("The size of the RTB 2020 cohort changed.")
  invisible(TRUE)
}

# ============================================================================
# PART A. RTB 2020 + BASE + DEATH + MIGRATION
# ============================================================================

# 04. FIX THE BASELINE COHORT ------------------------------------------------
# RTB 2020 defines membership, not base.parquet and not later registers.
baseline_ids <- open_dataset(path_rtb_base) |>
  dplyr::select(lop_nr) |>
  dplyr::distinct() |>
  dplyr::collect()
setDT(baseline_ids)
baseline_ids <- baseline_ids[!is.na(lop_nr)]
setkey(baseline_ids, lop_nr)

N_BASELINE <- nrow(baseline_ids)
cohort <- copy(baseline_ids)
check_unique_id(cohort, "RTB 2020 baseline")

# 04B. ATTACH DEMOGRAPHIC INFORMATION FROM BASE.PARQUET -----------------------
# RTB 2020 still defines membership. Base only supplies additional variables.
# Select columns before collect() to avoid reading the entire base file.
base_variables <- c(
  "lop_nr", "ater_p_nr", "fel_sen_p_nr", "date_of_death",
  "fodelse_ar", "fodelse_land_eu27_2020", "kon", "sex",
  "utl_sv_bakg_alt"
)

base_ds <- open_dataset(path_base) |>
  dplyr::select(dplyr::all_of(base_variables)) |>
  dplyr::collect()
setDT(base_ds)

# Restrict the source rows to RTB 2020 IDs, without duplicating base_ds.
base_small <- base_ds[baseline_ids, on = "lop_nr", nomatch = 0L]
rm(base_ds)

# A person-level update join must have one source row per person.
check_unique_id(base_small, "Base: RTB 2020 subset")
base_small[, date_of_death := as.IDate(date_of_death)]

# Add demographics by reference. Unmatched cohort members are retained.
base_cols <- setdiff(names(base_small), "lop_nr")
cohort[, base_present := 0L]
cohort[base_small, on = "lop_nr", base_present := 1L]
cohort[base_small, on = "lop_nr",
       (base_cols) := mget(paste0("i.", base_cols))]

# Calendar-year age (age attained in that year), not exact age on Jan 1.
# fodelse_ar is assumed to be a numeric/integer birth year.
cohort[, `:=`(
  age_2020 = 2020L - fodelse_ar,
  age_2021 = 2021L - fodelse_ar
)]
rm(base_small)
gc(verbose = FALSE)

# 05. OPTIONAL BUT USEFUL: PRESENCE IN RTB 2021 -----------------------------
# This is a presence indicator; absence does NOT automatically mean death.
followup_ids <- open_dataset(path_rtb_fu) |>
  dplyr::select(lop_nr) |>
  dplyr::distinct() |>
  dplyr::collect()
setDT(followup_ids)
followup_ids <- followup_ids[!is.na(lop_nr)]

cohort[, rtb2021_present := 0L]
cohort[followup_ids, on = "lop_nr", rtb2021_present := 1L]
rm(followup_ids)

# 06. DEATH ------------------------------------------------------------------
death <- open_dataset(path_death) |>
  dplyr::select(lop_nr, dodsdatn, icd, ulorsak) |>
  dplyr::collect()
setDT(death)
death <- death[baseline_ids, on = "lop_nr", nomatch = 0L]
death[, dodsdatn := as.IDate(dodsdatn)]

# If several death records exist for an individual, keep the first valid
# death date and the cause information from THAT SAME row. Do not remove
# the individual entirely because of a duplicated death record.
setorder(death, lop_nr, dodsdatn, na.last = TRUE)
death_person <- unique(death, by = "lop_nr")

cohort[death_person, on = "lop_nr", `:=`(
  dodsdatn = i.dodsdatn,
  icd      = i.icd,
  ulorsak  = i.ulorsak
)]
# Preserve both original dates. Prefer the death register date when present;
# otherwise use the base date. This is a provisional source-priority rule.
cohort[, death_date := as.IDate(fcoalesce(
  as.integer(dodsdatn), as.integer(date_of_death)
), origin = "1970-01-01")]
cohort[, `:=`(
  died = as.integer(!is.na(death_date)),
  died_2021 = as.integer(!is.na(death_date) &
    death_date >= as.IDate("2021-01-01") &
    death_date <= as.IDate("2021-12-31")),
  death_date_conflict = as.integer(!is.na(dodsdatn) &
    !is.na(date_of_death) & dodsdatn != date_of_death)
)]

# Preserve death information as a separate clean person-level file.
write_parquet(death_person,
              file.path(output_dir, "death_baseline_person.parquet"),
              compression = "zstd")
rm(death, death_person)
gc(verbose = FALSE)

# 07. MIGRATION --------------------------------------------------------------
# Keep all migration EVENTS for later time-varying residence analyses.
migration <- open_dataset(path_migration) |>
  dplyr::select(lop_nr, datumn, posttyp) |>
  dplyr::collect()
setDT(migration)
migration <- migration[baseline_ids, on = "lop_nr", nomatch = 0L]
migration[, datumn := as.IDate(datumn)]

# Codes taken from your existing R projects.
EMIGRATION_CODE  <- "Utv"
IMMIGRATION_CODE <- "Inv"

# A simple person-level summary: first recorded events of each type.
# This does not claim that a person stays emigrated after this date.
migration_emig <- migration[
  posttyp == EMIGRATION_CODE & !is.na(datumn),
  .(first_emigration_date = min(datumn)), by = lop_nr
]
migration_immig <- migration[
  posttyp == IMMIGRATION_CODE & !is.na(datumn),
  .(first_immigration_date = min(datumn)), by = lop_nr
]

cohort[, `:=`(emigrated = 0L, immigrated = 0L)]
cohort[migration_emig, on = "lop_nr", `:=`(
  emigrated = 1L,
  first_emigration_date = i.first_emigration_date
)]
cohort[migration_immig, on = "lop_nr", `:=`(
  immigrated = 1L,
  first_immigration_date = i.first_immigration_date
)]

write_parquet(migration,
              file.path(output_dir, "migration_baseline_events.parquet"),
              compression = "zstd")
rm(migration, migration_emig, migration_immig)
gc(verbose = FALSE)

check_cohort_size(cohort, N_BASELINE)
write_parquet(cohort,
              file.path(output_dir, "cohort2020_death_migration.parquet"),
              compression = "zstd")

# ============================================================================
# PART B. MiDAS DELFALL: ALL AVAILABLE YEARS, PERSON-YEAR RESULTS
# ============================================================================

# 08. ONE COMMON VARIABLE LIST FOR SICKNESS ABSENCE AND DISABILITY PENSION --
# fall_* defines the official continuous spell; del_* defines subperiods.
# The listed day totals are retained for separately labelled annual estimates.
fk_vars <- c(
  "lop_nr",
  "fall_from_datum", "fall_tom_datum",
  "del_from_datum", "del_tom_datum",
  "omfattning", "del_dagar_brutto", "del_dagar_netto"
)

# 09. REUSABLE MiDAS EXTRACTION FUNCTION (YOUR SECTION 29) ------------------
extract_fk_spells <- function(path, selected_vars, baseline_ids) {

  # Open either a single file or a directory of Parquet parts lazily.
  ds <- open_dataset(path, format = "parquet")

  # Five fields are essential for the yearly expansion.
  required_vars <- c(
    "lop_nr", "fall_from_datum", "fall_tom_datum",
    "del_from_datum", "del_tom_datum"
  )
  missing_required <- setdiff(required_vars, names(ds))
  if (length(missing_required)) {
    stop("Essential MiDAS fields missing in ", path, ": ",
         paste(missing_required, collapse = ", "))
  }

  # Select ONLY requested columns available in this file.
  # IMPORTANT: No calendar-year restriction at this stage.
  # Both retrospective and prospective records remain available.
  present_vars <- intersect(selected_vars, names(ds))
  DT <- ds |>
    dplyr::select(dplyr::all_of(present_vars)) |>
    dplyr::collect()
  setDT(DT)

  # Match to the fixed RTB 2020 population.
  # Unlike the cohort, MiDAS legitimately contains MANY rows per person.
  DT <- DT[baseline_ids, on = "lop_nr", nomatch = 0L]

  # Optional quantities absent from a source are left as NA, not zero.
  for (v in c("omfattning", "del_dagar_brutto", "del_dagar_netto")) {
    if (!v %in% names(DT)) DT[, (v) := NA_real_]
  }

  # Integer-based date representation used in your earlier programs.
  for (v in c("fall_from_datum", "fall_tom_datum",
              "del_from_datum", "del_tom_datum")) {
    set(DT, j = v, value = as.IDate(DT[[v]]))
  }

  message(basename(path), ": ", format(nrow(DT), big.mark = ","),
          " delfall rows for RTB 2020 persons")
  return(DT)
}

# 10. REUSABLE PERSON-YEAR SUMMARY FUNCTION ----------------------------------
make_fk_person_year <- function(DT, prefix) {

  # Only valid compensated subperiod intervals can generate annual days.
  # The original extracted DT can still be retained if desired.
  DT <- DT[
    !is.na(fall_from_datum) & !is.na(fall_tom_datum) &
    fall_from_datum <= fall_tom_datum &
    !is.na(del_from_datum) & !is.na(del_tom_datum) &
    del_from_datum <= del_tom_datum
  ]

  if (nrow(DT) == 0L) stop("No valid delfall intervals for ", prefix)

  # Chronological sorting by reference is efficient for large data.tables.
  setorder(DT, lop_nr, fall_from_datum, fall_tom_datum,
           del_from_datum, del_tom_datum)

  # Repeated fall_* dates represent ONE official continuous case.
  # Multiple del_* rows within it are subperiods, NOT new cases.
  DT[, spell_id := rleid(fall_from_datum, fall_tom_datum), by = lop_nr]

  # Expand subperiods by calendar year: only create rows for years touched.
  DT[, `:=`(
    start_year = as.integer(format(del_from_datum, "%Y")),
    end_year   = as.integer(format(del_tom_datum, "%Y"))
  )]
  DT[, n_years := end_year - start_year + 1L]

  # This vectorized expansion avoids calling seq.int() in millions of
  # separate groups. Each source row gets n_years annual copies.
  row_index <- rep.int(seq_len(nrow(DT)), DT$n_years)
  annual <- DT[row_index, .(
    lop_nr, spell_id, del_from_datum, del_tom_datum,
    omfattning, del_dagar_brutto, del_dagar_netto
  )]
  annual[, year := sequence(DT$n_years, from = DT$start_year)]
  rm(row_index)

  # Intersect each compensated subperiod with its calendar year.
  annual[, `:=`(
    year_start = as.IDate(paste0(year, "-01-01")),
    year_end   = as.IDate(paste0(year, "-12-31"))
  )]
  annual[, `:=`(
    overlap_start = pmax(del_from_datum, year_start),
    overlap_end   = pmin(del_tom_datum, year_end)
  )]
  annual[, brutto_days_year :=
           as.integer(overlap_end - overlap_start) + 1L]

  # Graded net days: unknown OMFATTNING stays missing (NOT assumed 100%).
  annual[, netto_days_year := brutto_days_year * omfattning]

  # Approximate annual allocation of supplied register totals, assuming
  # a uniform distribution across days within each del_* subperiod.
  annual[, year_share := brutto_days_year /
           (as.integer(del_tom_datum - del_from_datum) + 1L)]
  annual[, `:=`(
    brutto_recorded_alloc = del_dagar_brutto * year_share,
    netto_recorded_alloc  = del_dagar_netto  * year_share
  )]

  # Collapse to one row per person and year WITH a benefit interval.
  # If ANY contributing OMFATTNING is unknown, the net sum stays NA.
  person_year <- annual[, .(
    yes           = 1L,
    n_spells      = uniqueN(spell_id),
    brutto_days   = sum(brutto_days_year),
    netto_days    = if (anyNA(netto_days_year)) NA_real_
                    else sum(netto_days_year),
    missing_extent = as.integer(anyNA(omfattning)),
    brutto_recorded_alloc = if (anyNA(brutto_recorded_alloc)) NA_real_
                            else sum(brutto_recorded_alloc),
    netto_recorded_alloc  = if (anyNA(netto_recorded_alloc)) NA_real_
                            else sum(netto_recorded_alloc)
  ), by = .(lop_nr, year)]

  # Create distinct SA/DP column names (sa_yes, dp_yes, etc.).
  value_cols <- setdiff(names(person_year), c("lop_nr", "year"))
  setnames(person_year, value_cols, paste0(prefix, "_", value_cols))
  setorder(person_year, lop_nr, year)
  return(person_year)
}

# 11. SICKNESS ABSENCE: EXTRACT, ANNUALIZE, SAVE ------------------------------
# Process SA first, then free memory before reading DP.
fk_sjp <- extract_fk_spells(
  path = path_fk_sjp,
  selected_vars = fk_vars,
  baseline_ids = baseline_ids
)
sa_person_year <- make_fk_person_year(fk_sjp, prefix = "sa")
write_parquet(sa_person_year,
              file.path(output_dir, "fk_sjp_person_year_all.parquet"),
              compression = "zstd")
rm(fk_sjp, sa_person_year)
gc(verbose = FALSE)

# 12. DISABILITY PENSION: SAME FUNCTIONS -------------------------------------
fk_dp <- extract_fk_spells(
  path = path_fk_dp,
  selected_vars = fk_vars,
  baseline_ids = baseline_ids
)
dp_person_year <- make_fk_person_year(fk_dp, prefix = "dp")
write_parquet(dp_person_year,
              file.path(output_dir, "fk_dp_person_year_all.parquet"),
              compression = "zstd")
rm(fk_dp, dp_person_year)
gc(verbose = FALSE)

# IMPORTANT ABOUT DAYS:
# - *_yes=1 indicates at least one compensated day in that calendar year.
# - *_brutto_days sums subperiod calendar days, NOT necessarily unique days;
#   overlapping subperiods can make this >365/366. Do not use this as a
#   unique-day outcome until overlaps have been addressed.
# - *_netto_days is based on OMFATTNING and is NA if any required extent
#   is missing. It is not necessarily identical to MiDAS recorded net days.
# - *_recorded_alloc columns are proportional annual ALLOCATIONS of the
#   register totals, not exact dated benefit payments.
# - An ABSENT person-year means no observed valid benefit interval in this
#   extracted file. Do not automatically call it zero if data coverage is
#   incomplete or if the person was not at risk / not resident in that year.

# ============================================================================
# PART C. SELECTED LISA VARIABLES, 2020 AND 2021
# ============================================================================

# 13. VARIABLES FROM YOUR EXISTING LISA SECTION 14 --------------------------
# Duplicates (a_los_dag, ald_pens, akt_ers_n_dag_mi_das) were removed.
lisa_vars <- c(
  "sun2020niva", "ssyk4_2012_j16",
  # Study participation
  "stud_delt", "fo_delt", "hs_delt", "stud",
  # Parental leave
  "for_led", "for_peng_ndag_mi_das",
  # Sickness, work injury, rehabilitation
  "sjuk_p_bdag_mi_das", "sjuk_p_ndag_mi_das",
  "sjuk_re", "sjuk_sum_ndag_mi_das",
  # Unemployment
  "arb_los", "a_los_dag", "arb_los_typ", "akassa", "a_del_dag",
  # Main labour-market / pension indicators
  "syss_stat19", "ald_pens", "bas",
  # Sickness/activity compensation
  "sjuk_ers_b_dag_mi_das", "sjuk_ers_n_dag_mi_das",
  "sjuk_ers_belopp_mi_das", "akt_ers_n_dag_mi_das",
  "ink_kalla5_sjuk_akt",
  # RAKS income sources
  "raks_forvink", "raks_stud_ink", "raks_vard_ink",
  "raks_sjuk_ink", "raks_arblos_ink", "raks_for_tid_ink",
  "raks_ek_bis_ink", "raks_utb_bidr_ink", "raks_ald_pens_ink",
  # RAKS proportions
  "raks_andel_forvink", "raks_andel_stud_ink",
  "raks_andel_vard_ink", "raks_andel_sjuk_ink",
  "raks_andel_arblos_ink", "raks_andel_for_tid_ink",
  "raks_andel_ek_bis_ink", "raks_andel_utb_bidr_ink",
  "raks_andel_ald_pens_ink",
  # Main attachment to income/employment
  "raks_huv_ink_kalla", "huv_ink_kalla", "raks_huvudanknytning",
  # Economic support
  "andel_ink_kalla8_ek_bis", "ink_kalla8_ek_bis",
  # Labour-market programme
  "am_pol", "am_pol_typ",
  # Family-related / other payments
  "soc_bidr_fam", "soc_bidr_hb", "soc_bidr_typ_f",
  "h_kap_ers", "merk_ers_v"
)

# 14. YOUR EXISTING extract_lisa() FUNCTION, SLIGHTLY REFINED ---------------
extract_lisa <- function(path, variables, ids, suffix) {

  ds <- open_dataset(path)

  # Skip year-specific variables absent from that year's file.
  available <- intersect(variables, names(ds))
  absent <- setdiff(variables, names(ds))
  if (length(absent)) {
    message(basename(path), " has no: ", paste(absent, collapse = ", "))
  }

  DT <- ds |>
    dplyr::select(lop_nr, dplyr::all_of(available)) |>
    dplyr::collect()
  setDT(DT)

  # Preserve only RTB 2020 people; do not redefine cohort membership.
  DT <- DT[ids, on = "lop_nr", nomatch = 0L]

  # Exact duplicate rows are harmless. Conflicting rows for the same
  # person are NOT silently collapsed or picked at random.
  DT <- unique(DT)
  check_unique_id(DT, paste0("LISA ", suffix))

  old_names <- setdiff(names(DT), "lop_nr")
  setnames(DT, old_names, paste0(old_names, suffix))
  return(DT)
}

# 15. LISA 2020 --------------------------------------------------------------
lisa_bl <- extract_lisa(
  path = path_lisa_base,
  variables = lisa_vars,
  ids = baseline_ids,
  suffix = "_bl"
)

bl_cols <- setdiff(names(lisa_bl), "lop_nr")
cohort[lisa_bl, on = "lop_nr", (bl_cols) := mget(paste0("i.", bl_cols))]
rm(lisa_bl)
gc(verbose = FALSE)

# 16. LISA 2021 --------------------------------------------------------------
lisa_fu <- extract_lisa(
  path = path_lisa_fu,
  variables = lisa_vars,
  ids = baseline_ids,
  suffix = "_fu"
)

fu_cols <- setdiff(names(lisa_fu), "lop_nr")
cohort[lisa_fu, on = "lop_nr", (fu_cols) := mget(paste0("i.", fu_cols))]
rm(lisa_fu)
gc(verbose = FALSE)

check_cohort_size(cohort, N_BASELINE)
check_unique_id(cohort, "Final RTB 2020 cohort + LISA")
write_parquet(cohort,
              file.path(output_dir, "cohort2020_death_migration_lisa.parquet"),
              compression = "zstd")

# ============================================================================
# FIRST DESCRIPTIVE OUTPUT: BENEFITS AMONG RTB 2020 COHORT, 2019-2021
# ============================================================================
# The FULL-HISTORY person-year Parquet files remain unchanged.
# This is a simple starting table for the research group (not 14/9 states).

# 17. EXTRACT 2019-2021 FROM SAVED WHOLE-HISTORY FILES -----------------------
sa_short <- open_dataset(
  file.path(output_dir, "fk_sjp_person_year_all.parquet")
) |>
  dplyr::filter(year >= 2019L, year <= 2021L) |>
  dplyr::select(lop_nr, year) |>
  dplyr::collect()
setDT(sa_short)

dp_short <- open_dataset(
  file.path(output_dir, "fk_dp_person_year_all.parquet")
) |>
  dplyr::filter(year >= 2019L, year <= 2021L) |>
  dplyr::select(lop_nr, year) |>
  dplyr::collect()
setDT(dp_short)

# 18. FIRST THREE-YEAR TABLE ------------------------------------------------
# Each MiDAS person-year file has one row per lop_nr/year with benefits.
preliminary <- data.table(year = 2019:2021)
sa_counts <- sa_short[, .(n_sa = uniqueN(lop_nr)), by = year]
dp_counts <- dp_short[, .(n_dp = uniqueN(lop_nr)), by = year]
preliminary <- merge(preliminary, sa_counts, by = "year", all.x = TRUE)
preliminary <- merge(preliminary, dp_counts, by = "year", all.x = TRUE)
preliminary[is.na(n_sa), n_sa := 0L]
preliminary[is.na(n_dp), n_dp := 0L]

# These are shares of the fixed RTB 2020 cohort, NOT prevalence estimates
# among all people eligible/resident in each individual calendar year.
preliminary[, `:=`(
  denominator_rtb2020 = N_BASELINE,
  pct_sa_of_rtb2020 = round(100 * n_sa / N_BASELINE, 2),
  pct_dp_of_rtb2020 = round(100 * n_dp / N_BASELINE, 2)
)]
print(preliminary)

fwrite(preliminary,
       file.path(output_dir, "preliminary_benefits_2019_2021.csv"))

# 19. FINISH -----------------------------------------------------------------
message("Saved all outputs to: ", output_dir)
# No 14-state / 9-state classification is made in this first pipeline.
