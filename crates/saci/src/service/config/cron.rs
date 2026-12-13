//! Cron expression parsing and timezone-aware calendar scheduling.
//!
//! Supports standard 5-field (`min hour dom month dow`) and 6-field
//! (`sec min hour dom month dow`) cron expressions, standard macros
//! (`@yearly`, `@annually`, `@monthly`, `@weekly`, `@daily`, `@midnight`,
//! `@hourly`), and timezone-aware evaluation using UTC, fixed offsets
//! (`+HH:MM`/`-HH:MM`), and any IANA zone from the compiled-in tz database
//! (chrono-tz, through [`arrow_array::timezone::Tz`]).

use arrow_array::timezone::Tz;
use chrono::{DateTime, Datelike, LocalResult, NaiveDate, NaiveDateTime, TimeZone, Timelike, Utc};

/// Maximum search horizon when computing the next cron fire time (~9 years: covers the
/// 8-year gap between Feb 29 dates around 2100).
const MAX_SEARCH_SECONDS: i64 = 9 * 366 * 86_400;

/// Bitmask-backed set of valid values for a single cron field.
#[derive(Debug, Clone, PartialEq, Eq)]
struct FieldSet {
    /// Allowed values in `[min, max]`.
    bits: u64,
    /// Whether the field was written as a bare `*` (relevant for DOM/DOW Vixie rule).
    wildcard: bool,
}

impl FieldSet {
    fn contains(&self, val: u8) -> bool {
        val < 64 && (self.bits & (1u64 << val)) != 0
    }
}

/// Timezone used to evaluate local calendar fields for a [`CronSchedule`].
#[derive(Debug, Clone, Copy)]
pub struct CronTimezone(Tz);

impl CronTimezone {
    /// Parse a timezone name or fixed offset string.
    ///
    /// Accepts `"UTC"`, `"GMT"`, `"Z"`, `"Etc/UTC"`, `"Etc/GMT"` (any case), fixed offsets
    /// (`+HH:MM`, `-HH:MM`, `+HHMM`, `-HHMM`, `+HH`, `-HH`, `+H`, `+H:MM`) and any IANA zone name
    /// of the tz database compiled into the binary, such as `America/New_York` or `Etc/GMT+5`.
    /// IANA names are case-sensitive.
    ///
    /// # Errors
    ///
    /// Returns an error naming the invalid timezone when unrecognized.
    pub fn parse(spec: &str) -> Result<Self, String> {
        let trimmed = spec.trim();
        if trimmed.is_empty() {
            return Err("timezone cannot be empty".to_string());
        }
        let unknown = || format!("unknown or unsupported timezone '{trimmed}'");
        let name = if ["UTC", "GMT", "Z", "Etc/UTC", "Etc/GMT", "Etc/UCT"]
            .iter()
            .any(|alias| alias.eq_ignore_ascii_case(trimmed))
        {
            "UTC".to_string()
        } else if trimmed.starts_with(['+', '-']) {
            canonical_fixed_offset(trimmed).ok_or_else(unknown)?
        } else {
            trimmed.to_string()
        };
        name.parse::<Tz>().map(Self).map_err(|_| unknown())
    }

    /// The zone-local calendar time of a UTC unix timestamp.
    fn local(&self, utc_secs: i64) -> Option<DateTime<Tz>> {
        Some(DateTime::<Utc>::from_timestamp(utc_secs, 0)?.with_timezone(&self.0))
    }

    /// Convert a UTC unix timestamp to local `(year, month, day, hour, minute, second, weekday_sun0)`.
    fn to_local_parts(self, utc_secs: i64) -> Option<(i32, u8, u8, u8, u8, u8, u8)> {
        let l = self.local(utc_secs)?;
        Some((
            l.year(),
            l.month() as u8,
            l.day() as u8,
            l.hour() as u8,
            l.minute() as u8,
            l.second() as u8,
            l.weekday().num_days_from_sunday() as u8,
        ))
    }

    /// Whether `utc_secs` is the second pass through a wall-clock time that a DST fall-back
    /// repeats.
    fn is_repeated_local_time(&self, utc_secs: i64) -> bool {
        let Some(l) = self.local(utc_secs) else {
            return false;
        };
        matches!(
            self.0.from_local_datetime(&l.naive_local()),
            LocalResult::Ambiguous(first, _) if first.timestamp() != utc_secs
        )
    }
}

/// Normalise a fixed-offset spelling (`+5`, `+05`, `+0530`, `+5:30`, `+05:30`) to `±HH:MM`.
///
/// Returns `None` for anything else, including minutes above 59 and hours above 23.
fn canonical_fixed_offset(spec: &str) -> Option<String> {
    let (&sign, rest) = spec.as_bytes().split_first()?;
    if sign != b'+' && sign != b'-' {
        return None;
    }
    let (h, m) = match rest {
        [h] => ([b'0', *h], *b"00"),
        [h1, h2] => ([*h1, *h2], *b"00"),
        [h, b':', m1, m2] => ([b'0', *h], [*m1, *m2]),
        [h1, h2, m1, m2] => ([*h1, *h2], [*m1, *m2]),
        [h1, h2, b':', m1, m2] => ([*h1, *h2], [*m1, *m2]),
        _ => return None,
    };
    if !h.iter().chain(&m).all(u8::is_ascii_digit) {
        return None;
    }
    let hours = (h[0] - b'0') * 10 + (h[1] - b'0');
    let minutes = (m[0] - b'0') * 10 + (m[1] - b'0');
    (hours <= 23 && minutes <= 59).then(|| format!("{}{hours:02}:{minutes:02}", sign as char))
}

/// Parsed cron schedule paired with its timezone.
#[derive(Debug, Clone)]
pub struct CronSchedule {
    seconds: FieldSet,
    minutes: FieldSet,
    hours: FieldSet,
    dom: FieldSet,
    months: FieldSet,
    dow: FieldSet,
    timezone: CronTimezone,
}

impl CronSchedule {
    /// Parse a cron expression (`expr`) and optional timezone (`timezone`, defaults to UTC).
    ///
    /// Accepts 5-field (`min hour dom month dow`) and 6-field
    /// (`sec min hour dom month dow`) expressions as well as `@yearly`,
    /// `@annually`, `@monthly`, `@weekly`, `@daily`, `@midnight`, and `@hourly`.
    ///
    /// A local time that a DST spring-forward skips never fires. At a fall-back, a schedule with
    /// a fixed hour fires once, at the first occurrence; with `*` in the hour field it fires
    /// every real hour.
    ///
    /// # Errors
    ///
    /// Returns a descriptive error string when the expression or timezone is invalid.
    pub fn parse(expr: &str, timezone: Option<&str>) -> Result<Self, String> {
        let tz = CronTimezone::parse(timezone.unwrap_or("UTC"))?;
        let expanded = expand_macro(expr.trim());
        let fields: Vec<&str> = expanded.split_whitespace().collect();
        let (sec_str, min_str, hour_str, dom_str, month_str, dow_str) = match fields.as_slice() {
            [min, hour, dom, month, dow] => ("0", *min, *hour, *dom, *month, *dow),
            [sec, min, hour, dom, month, dow] => (*sec, *min, *hour, *dom, *month, *dow),
            _ => {
                return Err(format!(
                    "cron expression '{expr}' must have 5 or 6 whitespace-separated fields (got {})",
                    fields.len()
                ));
            }
        };

        let seconds = parse_field(sec_str, 0, 59, None).map_err(|e| format!("seconds: {e}"))?;
        let minutes = parse_field(min_str, 0, 59, None).map_err(|e| format!("minutes: {e}"))?;
        let hours = parse_field(hour_str, 0, 23, None).map_err(|e| format!("hours: {e}"))?;
        let dom = parse_field(dom_str, 1, 31, None).map_err(|e| format!("day-of-month: {e}"))?;
        let months = parse_field(month_str, 1, 12, Some(parse_month_name))
            .map_err(|e| format!("month: {e}"))?;
        let mut dow = parse_field(dow_str, 0, 7, Some(parse_dow_name))
            .map_err(|e| format!("day-of-week: {e}"))?;
        // Normalize Sunday: both 0 and 7 mean Sunday (0).
        if dow.contains(7) {
            dow.bits |= 1u64 << 0;
            dow.bits &= !(1u64 << 7);
        }

        // Verify that the DOM/month combination can exist (e.g. Feb 30 is impossible). With
        // both DOM and DOW restricted the DOW supplies dates in every month (Vixie OR rule).
        if !dom.wildcard && dow.wildcard && !has_possible_month_day(&months, &dom) {
            return Err(format!(
                "cron expression '{expr}' matches no calendar date (impossible day-of-month for selected months)"
            ));
        }

        Ok(Self {
            seconds,
            minutes,
            hours,
            dom,
            months,
            dow,
            timezone: tz,
        })
    }

    /// Return the parsed timezone.
    pub fn timezone(&self) -> &CronTimezone {
        &self.timezone
    }

    /// Whether the calendar date matches the month, DOM, and DOW constraints.
    fn matches_date(&self, month: u8, day: u8, dow: u8) -> bool {
        if !self.months.contains(month) {
            return false;
        }
        let dom_match = self.dom.contains(day);
        let dow_match = self.dow.contains(dow);
        if !self.dom.wildcard && !self.dow.wildcard {
            dom_match || dow_match
        } else {
            dom_match && dow_match
        }
    }

    /// Compute the next fire timestamp in Unix milliseconds strictly after `after_unix_ms`.
    pub fn next_after_ms(&self, after_unix_ms: u64) -> Option<u64> {
        let mut utc_secs = i64::try_from(after_unix_ms / 1000).ok()? + 1;
        let limit = utc_secs.saturating_add(MAX_SEARCH_SECONDS);

        while utc_secs <= limit {
            let (_year, month, day, hour, minute, second, dow) =
                self.timezone.to_local_parts(utc_secs)?;

            if !self.matches_date(month, day, dow) {
                // Advance safely to 21:00:00 (or past the current hour if >= 21) without
                // overshooting a 23-hour DST spring-forward day.
                let jump = if hour < 21 {
                    (i64::from(21 - hour) * 3600 - i64::from(minute) * 60 - i64::from(second))
                        .max(1)
                } else {
                    (3600 - (i64::from(minute) * 60 + i64::from(second))).max(1)
                };
                utc_secs += jump;
                continue;
            }

            if !self.hours.contains(hour) {
                let jump = (i64::from(59 - minute) * 60 + i64::from(60 - second)).max(1);
                utc_secs += jump;
                continue;
            }

            if !self.minutes.contains(minute) {
                let jump = i64::from(60 - second).max(1);
                utc_secs += jump;
                continue;
            }

            if !self.seconds.contains(second) {
                utc_secs += 1;
                continue;
            }

            // A fall-back repeats a wall-clock hour; a fixed-hour job fires on its first pass only.
            if !self.hours.wildcard && self.timezone.is_repeated_local_time(utc_secs) {
                utc_secs += 1;
                continue;
            }

            return u64::try_from(utc_secs).ok().map(|s| s * 1000);
        }

        None
    }
}

fn expand_macro(expr: &str) -> &str {
    match expr.to_ascii_lowercase().as_str() {
        "@yearly" | "@annually" => "0 0 0 1 1 *",
        "@monthly" => "0 0 0 1 * *",
        "@weekly" => "0 0 0 * * 0",
        "@daily" | "@midnight" => "0 0 0 * * *",
        "@hourly" => "0 0 * * * *",
        _ => expr,
    }
}

fn has_possible_month_day(months: &FieldSet, dom: &FieldSet) -> bool {
    const MAX_DAYS: [u8; 13] = [0, 31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    for m in 1..=12u8 {
        if !months.contains(m) {
            continue;
        }
        for d in 1..=MAX_DAYS[m as usize] {
            if dom.contains(d) {
                return true;
            }
        }
    }
    false
}

fn parse_field(
    raw: &str,
    min: u8,
    max: u8,
    name_fn: Option<fn(&str) -> Option<u8>>,
) -> Result<FieldSet, String> {
    if raw.is_empty() {
        return Err("empty field".to_string());
    }
    // `*/N` still spans the whole range, so it counts as unrestricted for the
    // day-of-month and day-of-week rule, as in Vixie cron.
    let wildcard = raw.starts_with('*');
    let mut bits = 0u64;

    for part in raw.split(',') {
        if part.is_empty() {
            return Err(format!("empty list item in '{raw}'"));
        }
        let (range_part, step) = match part.split_once('/') {
            Some((lhs, rhs)) => {
                let s = rhs
                    .parse::<u8>()
                    .map_err(|_| format!("invalid step '{rhs}'"))?;
                if s == 0 {
                    return Err("step must be at least 1".to_string());
                }
                (lhs, s)
            }
            None => (part, 1),
        };

        let (start, end) = if range_part == "*" {
            (min, max)
        } else if let Some((a, b)) = range_part.split_once('-') {
            let start = parse_atom(a, min, max, name_fn)?;
            let end = parse_atom(b, min, max, name_fn)?;
            if start > end {
                return Err(format!("range start {start} exceeds end {end}"));
            }
            (start, end)
        } else {
            let val = parse_atom(range_part, min, max, name_fn)?;
            if step == 1 { (val, val) } else { (val, max) }
        };

        let mut v = start;
        while v <= end {
            bits |= 1u64 << v;
            match v.checked_add(step) {
                Some(next) => v = next,
                None => break,
            }
        }
    }

    if bits == 0 {
        return Err(format!("field '{raw}' matched no values"));
    }

    Ok(FieldSet { bits, wildcard })
}

fn parse_atom(
    raw: &str,
    min: u8,
    max: u8,
    name_fn: Option<fn(&str) -> Option<u8>>,
) -> Result<u8, String> {
    let val = if let Some(named) = name_fn.and_then(|f| f(raw)) {
        named
    } else {
        raw.parse::<u8>()
            .map_err(|_| format!("invalid value '{raw}'"))?
    };
    if val < min || val > max {
        return Err(format!("value {val} out of range {min}..={max}"));
    }
    Ok(val)
}

fn parse_month_name(s: &str) -> Option<u8> {
    match s.to_ascii_uppercase().as_str() {
        "JAN" => Some(1),
        "FEB" => Some(2),
        "MAR" => Some(3),
        "APR" => Some(4),
        "MAY" => Some(5),
        "JUN" => Some(6),
        "JUL" => Some(7),
        "AUG" => Some(8),
        "SEP" => Some(9),
        "OCT" => Some(10),
        "NOV" => Some(11),
        "DEC" => Some(12),
        _ => None,
    }
}

fn parse_dow_name(s: &str) -> Option<u8> {
    match s.to_ascii_uppercase().as_str() {
        "SUN" => Some(0),
        "MON" => Some(1),
        "TUE" => Some(2),
        "WED" => Some(3),
        "THU" => Some(4),
        "FRI" => Some(5),
        "SAT" => Some(6),
        _ => None,
    }
}

/// Parse an arbitrary ISO-8601/RFC3339 or unix-ms timestamp string to Unix milliseconds.
pub(crate) fn parse_timestamp_utc_ms(raw: &str, end_of_day_for_date: bool) -> Result<i64, String> {
    let trimmed = raw.trim();
    if trimmed.len() == 8
        && trimmed.bytes().all(|b| b.is_ascii_digit())
        && let Ok(date) = NaiveDate::parse_from_str(trimmed, "%Y%m%d")
        && (1970..=2199).contains(&date.year())
    {
        let ndt = if end_of_day_for_date {
            date.and_hms_milli_opt(23, 59, 59, 999)
        } else {
            date.and_hms_milli_opt(0, 0, 0, 0)
        }
        .ok_or_else(|| format!("invalid date '{trimmed}'"))?;
        return Ok(ndt.and_utc().timestamp_millis());
    }
    if let Ok(ms) = trimmed.parse::<i64>() {
        return Ok(ms);
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(trimmed) {
        return Ok(dt.timestamp_millis());
    }
    if let Ok(ndt) = NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%d %H:%M:%S")
        .or_else(|_| NaiveDateTime::parse_from_str(trimmed, "%Y-%m-%dT%H:%M:%S"))
    {
        return Ok(ndt.and_utc().timestamp_millis());
    }
    if let Ok(date) = NaiveDate::parse_from_str(trimmed, "%Y-%m-%d") {
        let ndt = if end_of_day_for_date {
            date.and_hms_milli_opt(23, 59, 59, 999)
        } else {
            date.and_hms_milli_opt(0, 0, 0, 0)
        }
        .ok_or_else(|| format!("invalid date '{trimmed}'"))?;
        return Ok(ndt.and_utc().timestamp_millis());
    }
    Err(format!(
        "invalid timestamp '{trimmed}': expected RFC3339, YYYY-MM-DD, YYYY-MM-DD HH:MM:SS, or unix_ms integer"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc_ms(y: i32, m: u32, d: u32, hh: u32, mm: u32, ss: u32) -> u64 {
        NaiveDate::from_ymd_opt(y, m, d)
            .unwrap()
            .and_hms_opt(hh, mm, ss)
            .unwrap()
            .and_utc()
            .timestamp_millis() as u64
    }

    #[test]
    fn parses_five_and_six_field_expressions_and_macros() {
        let every_15 = CronSchedule::parse("*/15 * * * *", None).expect("5-field");
        let after = utc_ms(2026, 5, 1, 10, 14, 0);
        assert_eq!(
            every_15.next_after_ms(after),
            Some(utc_ms(2026, 5, 1, 10, 15, 0))
        );

        let six_field = CronSchedule::parse("30 0 12 * * MON-FRI", None).expect("6-field");
        // 2026-05-02 is Saturday -> next weekday is Monday 2026-05-04 12:00:30 UTC.
        let sat = utc_ms(2026, 5, 2, 10, 0, 0);
        assert_eq!(
            six_field.next_after_ms(sat),
            Some(utc_ms(2026, 5, 4, 12, 0, 30))
        );

        let hourly = CronSchedule::parse("@hourly", None).expect("@hourly");
        assert_eq!(
            hourly.next_after_ms(utc_ms(2026, 5, 1, 10, 59, 59)),
            Some(utc_ms(2026, 5, 1, 11, 0, 0))
        );
    }

    #[test]
    fn timezone_and_dst_transitions_are_respected() {
        // America/New_York on 2026-03-08 (US spring forward: 02:00 EST -> 03:00 EDT).
        // 09:00 local in EST (2026-03-07) is 14:00 UTC.
        // 09:00 local in EDT (2026-03-08) is 13:00 UTC.
        let sched = CronSchedule::parse("0 9 * * *", Some("America/New_York")).expect("ny tz");
        assert_eq!(
            sched.next_after_ms(utc_ms(2026, 3, 7, 13, 0, 0)),
            Some(utc_ms(2026, 3, 7, 14, 0, 0))
        );
        assert_eq!(
            sched.next_after_ms(utc_ms(2026, 3, 7, 14, 0, 0)),
            Some(utc_ms(2026, 3, 8, 13, 0, 0))
        );

        let fixed = CronSchedule::parse("30 14 * * *", Some("+05:30")).expect("fixed offset");
        // 14:30 +05:30 is 09:00 UTC.
        assert_eq!(
            fixed.next_after_ms(utc_ms(2026, 5, 1, 8, 59, 0)),
            Some(utc_ms(2026, 5, 1, 9, 0, 0))
        );
    }

    #[test]
    fn vixie_dom_dow_union_semantics() {
        // Both DOM (15) and DOW (FRI) constrained -> matches on 15th OR any Friday.
        let sched = CronSchedule::parse("0 0 15 * FRI", None).expect("dom+dow");
        // 2026-05-01 is Friday.
        assert_eq!(
            sched.next_after_ms(utc_ms(2026, 4, 30, 0, 0, 0)),
            Some(utc_ms(2026, 5, 1, 0, 0, 0))
        );
        // 2026-05-15 is also Friday; 2026-05-16 -> next Friday is 2026-05-22.
        assert_eq!(
            sched.next_after_ms(utc_ms(2026, 5, 15, 0, 0, 0)),
            Some(utc_ms(2026, 5, 22, 0, 0, 0))
        );
    }

    #[test]
    fn a_stepped_star_day_field_is_unrestricted_for_the_dom_dow_rule() {
        // `*/2` restricts DOM to odd days but counts as `*`, so DOM and DOW are
        // intersected: odd-day Mondays only. May 2026's Mondays are 4, 11, 18, 25.
        let sched = CronSchedule::parse("0 0 */2 * MON", None).expect("stepped dom");
        assert_eq!(
            sched.next_after_ms(utc_ms(2026, 5, 1, 0, 0, 0)),
            Some(utc_ms(2026, 5, 11, 0, 0, 0))
        );
        assert_eq!(
            sched.next_after_ms(utc_ms(2026, 5, 11, 0, 0, 0)),
            Some(utc_ms(2026, 5, 25, 0, 0, 0))
        );
    }

    #[test]
    fn rejects_invalid_expressions_and_timezones() {
        assert!(CronSchedule::parse("* * *", None).is_err());
        assert!(CronSchedule::parse("60 * * * *", None).is_err());
        assert!(CronSchedule::parse("0 0 30 2 *", None).is_err());
        assert!(CronSchedule::parse("* * * * *", Some("Mars/Olympus_Mons")).is_err());
    }

    #[test]
    fn dst_spring_forward_skips_nonexistent_hour_and_compact_date_parses_cleanly() {
        // 02:30 AM does not exist in America/New_York on 2026-03-08 (clocks jump 02:00 -> 03:00).
        // After 2026-03-07 02:30 EST (07:30 UTC), next fire must skip 2026-03-08 and land on 2026-03-09 02:30 EDT (06:30 UTC).
        let sched = CronSchedule::parse("30 2 * * *", Some("America/New_York")).expect("ny tz");
        assert_eq!(
            sched.next_after_ms(utc_ms(2026, 3, 7, 7, 30, 0)),
            Some(utc_ms(2026, 3, 9, 6, 30, 0))
        );

        // Fall-back on 2026-11-01 (01:00..02:00 EDT repeats as 01:00..02:00 EST); 02:30 local fires 2026-11-01 07:30 UTC.
        assert_eq!(
            sched.next_after_ms(utc_ms(2026, 10, 31, 6, 30, 0)),
            Some(utc_ms(2026, 11, 1, 7, 30, 0))
        );

        // Compact 8-digit YYYYMMDD parses as calendar date rather than 1970 unix_ms.
        assert_eq!(
            parse_timestamp_utc_ms("20260105", false).unwrap(),
            utc_ms(2026, 1, 5, 0, 0, 0) as i64
        );
        assert_eq!(
            parse_timestamp_utc_ms("20260105", true).unwrap(),
            utc_ms(2026, 1, 5, 23, 59, 59) as i64 + 999
        );
        assert_eq!(
            parse_timestamp_utc_ms("1700000000000", false).unwrap(),
            1_700_000_000_000
        );
    }

    #[test]
    fn dst_fall_back_fixed_hour_fires_once() {
        // 01:30 repeats on 2026-11-01 in America/New_York (EDT then EST); only the first fires.
        let sched = CronSchedule::parse("30 1 * * *", Some("America/New_York")).unwrap();
        assert_eq!(
            sched.next_after_ms(utc_ms(2026, 10, 31, 5, 30, 0)),
            Some(utc_ms(2026, 11, 1, 5, 30, 0))
        );
        assert_eq!(
            sched.next_after_ms(utc_ms(2026, 11, 1, 5, 30, 0)),
            Some(utc_ms(2026, 11, 2, 6, 30, 0))
        );
    }

    #[test]
    fn dst_fall_back_wildcard_hour_fires_every_real_hour() {
        let sched = CronSchedule::parse("30 * * * *", Some("America/New_York")).unwrap();
        let first = sched.next_after_ms(utc_ms(2026, 11, 1, 5, 30, 0));
        assert_eq!(first, Some(utc_ms(2026, 11, 1, 6, 30, 0)));
        assert_eq!(
            sched.next_after_ms(first.unwrap()),
            Some(utc_ms(2026, 11, 1, 7, 30, 0))
        );
    }

    #[test]
    fn zone_outside_old_table_uses_tzdata() {
        let sched = CronSchedule::parse("0 9 * * *", Some("America/Halifax")).unwrap();
        assert_eq!(
            sched.next_after_ms(utc_ms(2026, 7, 1, 0, 0, 0)),
            Some(utc_ms(2026, 7, 1, 12, 0, 0))
        );
        assert_eq!(
            sched.next_after_ms(utc_ms(2026, 1, 15, 0, 0, 0)),
            Some(utc_ms(2026, 1, 15, 13, 0, 0))
        );
    }

    #[test]
    fn africa_cairo_observes_dst() {
        let sched = CronSchedule::parse("0 9 * * *", Some("Africa/Cairo")).unwrap();
        assert_eq!(
            sched.next_after_ms(utc_ms(2025, 7, 1, 0, 0, 0)),
            Some(utc_ms(2025, 7, 1, 6, 0, 0))
        );
        assert_eq!(
            sched.next_after_ms(utc_ms(2025, 1, 15, 0, 0, 0)),
            Some(utc_ms(2025, 1, 15, 7, 0, 0))
        );
    }

    #[test]
    fn etc_gmt_zone_and_non_ascii_spec_do_not_panic() {
        let sched = CronSchedule::parse("0 12 * * *", Some("Etc/GMT+5")).unwrap();
        assert_eq!(
            sched.next_after_ms(utc_ms(2026, 5, 1, 0, 0, 0)),
            Some(utc_ms(2026, 5, 1, 17, 0, 0))
        );
        assert!(CronTimezone::parse("Etc/GMT\u{2212}5").is_err());
        assert!(CronTimezone::parse("+0\u{2212}5:00").is_err());
    }

    #[test]
    fn zone_spellings_and_rejections() {
        let next = |zone: &str| {
            CronSchedule::parse("0 0 * * *", Some(zone))
                .unwrap_or_else(|e| panic!("{zone}: {e}"))
                .next_after_ms(utc_ms(2026, 5, 1, 10, 0, 0))
        };
        for utc in ["utc", "Z", "GMT", "Etc/UTC", "+00:00"] {
            assert_eq!(next(utc), next("UTC"), "{utc}");
        }
        for east in ["+0200", "+02", "+2"] {
            assert_eq!(next(east), next("+02:00"), "{east}");
        }
        assert_eq!(next("+5:30"), next("+05:30"));
        for bad in ["+05:75", "+24:00", "++5:30", "+", "", "america/new_york"] {
            assert!(CronTimezone::parse(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn dom_or_dow_expression_is_accepted() {
        let sched = CronSchedule::parse("0 0 30 2 MON", None).expect("dom or dow");
        assert_eq!(
            sched.next_after_ms(utc_ms(2026, 1, 31, 0, 0, 0)),
            Some(utc_ms(2026, 2, 2, 0, 0, 0))
        );
        assert!(CronSchedule::parse("0 0 30 2 *", None).is_err());
    }

    #[test]
    fn search_horizon_spans_the_century_leap_gap() {
        let sched = CronSchedule::parse("0 0 29 2 *", None).unwrap();
        assert_eq!(
            sched.next_after_ms(utc_ms(2096, 3, 1, 0, 0, 0)),
            Some(utc_ms(2104, 2, 29, 0, 0, 0))
        );
    }
}
