use std::str::FromStr;

use chrono::{
    DateTime, Datelike, Days, FixedOffset, Local, NaiveDate, NaiveDateTime, NaiveTime, TimeZone,
    Timelike,
};
use cron::Schedule;
use serde::{Deserialize, Serialize};
use ulid::Ulid;

use crate::error::CoreError;

pub fn parse_duration_secs(raw: &str) -> Result<u64, CoreError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(CoreError::InvalidConfig("empty duration".to_string()));
    }

    let bytes = trimmed.as_bytes();
    let mut index = 0usize;
    let mut total = 0u64;
    let mut seen = [false; 4];

    while index < bytes.len() {
        let start = index;
        while index < bytes.len() && bytes[index].is_ascii_digit() {
            index += 1;
        }
        if index == start {
            return Err(invalid_duration(raw));
        }

        let amount: u64 = trimmed[start..index]
            .parse()
            .map_err(|_| invalid_duration(raw))?;
        if index >= bytes.len() {
            return Err(invalid_duration(raw));
        }

        let unit = bytes[index];
        index += 1;
        let (slot, multiplier) = match unit {
            b's' => (0, 1),
            b'm' => (1, 60),
            b'h' => (2, 3_600),
            b'd' => (3, 86_400),
            _ => return Err(invalid_duration(raw)),
        };
        if seen[slot] {
            return Err(CoreError::InvalidConfig(format!(
                "invalid duration '{raw}': duplicate unit '{}'",
                unit as char
            )));
        }
        seen[slot] = true;

        let seconds = amount
            .checked_mul(multiplier)
            .ok_or_else(|| duration_overflow(raw))?;
        total = total
            .checked_add(seconds)
            .ok_or_else(|| duration_overflow(raw))?;
    }

    if total == 0 {
        return Err(CoreError::InvalidConfig(
            "duration must be greater than zero".to_string(),
        ));
    }

    Ok(total)
}

fn invalid_duration(raw: &str) -> CoreError {
    CoreError::InvalidConfig(format!(
        "invalid duration '{raw}': expected <digits><s|m|h|d> pairs"
    ))
}

fn duration_overflow(raw: &str) -> CoreError {
    CoreError::InvalidConfig(format!("duration '{raw}' exceeds the u64 limit"))
}

pub fn parse_duration_range_secs(raw: &str) -> Result<(u64, u64), CoreError> {
    if let Some((min_raw, max_raw)) = raw.split_once("..") {
        let min = parse_duration_secs(min_raw)?;
        let max = parse_duration_secs(max_raw)?;
        if min > max {
            return Err(CoreError::InvalidConfig(format!(
                "invalid duration range '{raw}': minimum exceeds maximum"
            )));
        }
        return Ok((min, max));
    }

    let value = parse_duration_secs(raw)?;
    Ok((value, value))
}

pub fn utc_start_of_day_ms(now_ms: i64) -> i64 {
    const DAY_MS: i64 = 86_400_000;
    now_ms.div_euclid(DAY_MS) * DAY_MS
}

pub fn next_cron_epoch_ms(expr: &str, after_ms: i64) -> Result<i64, CoreError> {
    next_cron_epoch_ms_with_offset(expr, after_ms, 0)
}

fn next_cron_epoch_ms_with_offset(
    expr: &str,
    after_ms: i64,
    offset_secs: i32,
) -> Result<i64, CoreError> {
    let offset = FixedOffset::east_opt(offset_secs).ok_or_else(|| {
        CoreError::InvalidConfig(format!("invalid timezone offset: {offset_secs}"))
    })?;
    let after = DateTime::from_timestamp_millis(after_ms)
        .ok_or_else(|| CoreError::InvalidConfig(format!("invalid timestamp for cron: {after_ms}")))?
        .with_timezone(&offset);
    next_cron_epoch_ms_in(expr, &after)
}

fn next_cron_epoch_ms_in<Tz: TimeZone>(expr: &str, after: &DateTime<Tz>) -> Result<i64, CoreError> {
    let candidates = cron_candidates(expr)?;

    let mut next: Option<i64> = None;
    for candidate in candidates {
        let schedule = Schedule::from_str(&candidate).map_err(|error| {
            CoreError::InvalidConfig(format!("invalid cron expression '{expr}': {error}"))
        })?;
        if let Some(occurrence) = schedule.after(after).next() {
            let timestamp = occurrence.timestamp_millis();
            next = Some(next.map_or(timestamp, |current| current.min(timestamp)));
        }
    }

    next.ok_or_else(|| {
        CoreError::InvalidConfig(format!("cron expression has no next occurrence: '{expr}'"))
    })
}

fn cron_candidates(expr: &str) -> Result<Vec<String>, CoreError> {
    let fields: Vec<&str> = expr.split_whitespace().collect();
    match fields.len() {
        5 => {
            let dow = convert_unix_dow_field(fields[4])?;
            if !fields[2].starts_with('*') && !fields[4].starts_with('*') {
                Ok(vec![
                    format!(
                        "0 {} {} {} {} *",
                        fields[0], fields[1], fields[2], fields[3]
                    ),
                    format!("0 {} {} * {} {}", fields[0], fields[1], fields[3], dow),
                ])
            } else {
                Ok(vec![format!(
                    "0 {} {} {} {} {}",
                    fields[0], fields[1], fields[2], fields[3], dow
                )])
            }
        }
        6 | 7 => Ok(vec![fields.join(" ")]),
        _ => Err(CoreError::InvalidConfig(format!(
            "invalid cron expression '{expr}': expected 5, 6, or 7 fields"
        ))),
    }
}

fn convert_unix_dow_field(field: &str) -> Result<String, CoreError> {
    let mut converted = Vec::new();

    for item in field.split(',') {
        let item = item.trim();
        if item.is_empty() {
            return Err(invalid_dow(field));
        }

        if item == "*" || item.bytes().any(|byte| byte.is_ascii_alphabetic()) {
            converted.push(item.to_string());
            continue;
        }

        let (range_part, step_part) = match item.split_once('/') {
            Some((range, step)) => (range, Some(step)),
            None => (item, None),
        };

        let step = match step_part {
            Some(raw) => {
                let step: u32 = raw.parse().map_err(|_| invalid_dow(field))?;
                if step == 0 {
                    return Err(invalid_dow(field));
                }
                step
            }
            None => 1,
        };

        let (start, end) = if range_part == "*" {
            (0, 6)
        } else if let Some((start_raw, end_raw)) = range_part.split_once('-') {
            let start = parse_dow_number(start_raw, field)?;
            let end = parse_dow_number(end_raw, field)?;
            if start > end {
                return Err(invalid_dow(field));
            }
            (start, end)
        } else {
            let start = parse_dow_number(range_part, field)?;
            let end = if step_part.is_some() && start <= 6 {
                6
            } else {
                start
            };
            (start, end)
        };

        let mut days = Vec::new();
        let mut day = start;
        loop {
            let mapped = (day % 7) + 1;
            if !days.contains(&mapped) {
                days.push(mapped);
            }
            day = match day.checked_add(step) {
                Some(next) => next,
                None => break,
            };
            if day > end {
                break;
            }
        }

        if days.is_empty() {
            return Err(invalid_dow(field));
        }

        converted.push(
            days.iter()
                .map(u32::to_string)
                .collect::<Vec<_>>()
                .join(","),
        );
    }

    Ok(converted.join(","))
}

fn parse_dow_number(raw: &str, field: &str) -> Result<u32, CoreError> {
    let number: u32 = raw.parse().map_err(|_| invalid_dow(field))?;
    if number > 7 {
        return Err(invalid_dow(field));
    }
    Ok(number)
}

fn invalid_dow(field: &str) -> CoreError {
    CoreError::InvalidConfig(format!("invalid day-of-week field '{field}'"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeWindow {
    pub start_minute: u16,
    pub end_minute: u16,
}

pub fn parse_time_window(raw: &str) -> Result<TimeWindow, CoreError> {
    let trimmed = raw.trim();
    let (start_raw, end_raw) = if let Some(parts) = trimmed.split_once("..") {
        parts
    } else if let Some(parts) = trimmed.split_once('-') {
        parts
    } else {
        return Err(invalid_time_window(raw));
    };

    let start_minute = parse_clock_minute(start_raw)?;
    let end_minute = parse_clock_minute(end_raw)?;
    if start_minute >= end_minute {
        return Err(CoreError::InvalidConfig(format!(
            "invalid time window '{raw}': start must be before end"
        )));
    }

    Ok(TimeWindow {
        start_minute,
        end_minute,
    })
}

fn parse_clock_minute(raw: &str) -> Result<u16, CoreError> {
    let trimmed = raw.trim();
    let (hours_raw, minutes_raw) = trimmed
        .split_once(':')
        .ok_or_else(|| invalid_clock(trimmed))?;
    let hours: u16 = hours_raw.parse().map_err(|_| invalid_clock(trimmed))?;
    let minutes: u16 = minutes_raw.parse().map_err(|_| invalid_clock(trimmed))?;
    if hours > 23 || minutes > 59 {
        return Err(invalid_clock(trimmed));
    }
    Ok(hours * 60 + minutes)
}

fn invalid_clock(raw: &str) -> CoreError {
    CoreError::InvalidConfig(format!("invalid time '{raw}': expected HH:MM"))
}

fn invalid_time_window(raw: &str) -> CoreError {
    CoreError::InvalidConfig(format!("invalid time window '{raw}': expected HH:MM-HH:MM"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ScheduleTimezone {
    #[default]
    Local,
    Utc,
    FixedOffsetSecs(i32),
}

pub fn parse_timezone(raw: &str) -> Result<ScheduleTimezone, CoreError> {
    let trimmed = raw.trim();
    let lower = trimmed.to_ascii_lowercase();
    if lower == "local" {
        return Ok(ScheduleTimezone::Local);
    }
    if lower == "utc" {
        return Ok(ScheduleTimezone::Utc);
    }

    let bytes = trimmed.as_bytes();
    if bytes.len() != 6 || (bytes[0] != b'+' && bytes[0] != b'-') || bytes[3] != b':' {
        return Err(invalid_timezone(raw));
    }
    let hours: u32 = trimmed[1..3].parse().map_err(|_| invalid_timezone(raw))?;
    let minutes: u32 = trimmed[4..6].parse().map_err(|_| invalid_timezone(raw))?;
    if minutes > 59 {
        return Err(invalid_timezone(raw));
    }
    let magnitude =
        i32::try_from(hours * 3_600 + minutes * 60).map_err(|_| invalid_timezone(raw))?;
    let offset = if bytes[0] == b'-' {
        -magnitude
    } else {
        magnitude
    };
    if !(-43_200..=50_400).contains(&offset) {
        return Err(invalid_timezone(raw));
    }

    Ok(ScheduleTimezone::FixedOffsetSecs(offset))
}

fn invalid_timezone(raw: &str) -> CoreError {
    CoreError::InvalidConfig(format!(
        "invalid timezone '{raw}': use local, utc, or an offset such as -03:00"
    ))
}

fn timezone_offset_secs(timezone: ScheduleTimezone) -> i32 {
    match timezone {
        ScheduleTimezone::Local => Local::now().offset().local_minus_utc(),
        ScheduleTimezone::Utc => 0,
        ScheduleTimezone::FixedOffsetSecs(offset) => offset,
    }
}

fn timezone_string(timezone: ScheduleTimezone) -> Option<String> {
    match timezone {
        ScheduleTimezone::Local => None,
        ScheduleTimezone::Utc => Some("utc".to_string()),
        ScheduleTimezone::FixedOffsetSecs(offset) => Some(format_offset(offset)),
    }
}

fn format_offset(offset_secs: i32) -> String {
    let sign = if offset_secs < 0 { '-' } else { '+' };
    let magnitude = offset_secs.unsigned_abs();
    format!(
        "{sign}{:02}:{:02}",
        magnitude / 3_600,
        (magnitude % 3_600) / 60
    )
}

fn timezone_datetime(
    epoch_ms: i64,
    timezone: ScheduleTimezone,
) -> Result<DateTime<FixedOffset>, CoreError> {
    match timezone {
        ScheduleTimezone::Local => DateTime::from_timestamp_millis(epoch_ms)
            .map(|datetime| datetime.with_timezone(&Local).fixed_offset())
            .ok_or_else(|| CoreError::InvalidConfig(format!("invalid timestamp: {epoch_ms}"))),
        _ => {
            let offset = FixedOffset::east_opt(timezone_offset_secs(timezone))
                .ok_or_else(|| CoreError::InvalidConfig("invalid timezone offset".to_string()))?;
            DateTime::from_timestamp_millis(epoch_ms)
                .map(|datetime| datetime.with_timezone(&offset))
                .ok_or_else(|| CoreError::InvalidConfig(format!("invalid timestamp: {epoch_ms}")))
        }
    }
}

fn local_datetime(
    timezone: ScheduleTimezone,
    date: NaiveDate,
    minute_of_day: u16,
) -> Result<DateTime<FixedOffset>, CoreError> {
    let hours = u32::from(minute_of_day / 60);
    let minutes = u32::from(minute_of_day % 60);
    let time = NaiveTime::from_hms_opt(hours, minutes, 0)
        .ok_or_else(|| CoreError::InvalidConfig("invalid local time".to_string()))?;
    let naive = NaiveDateTime::new(date, time);
    match timezone {
        ScheduleTimezone::Local => Local
            .from_local_datetime(&naive)
            .earliest()
            .or_else(|| Local.from_local_datetime(&naive).latest())
            .map(|datetime| datetime.fixed_offset())
            .ok_or_else(|| CoreError::InvalidConfig("ambiguous local time".to_string())),
        _ => {
            let offset = FixedOffset::east_opt(timezone_offset_secs(timezone))
                .ok_or_else(|| CoreError::InvalidConfig("invalid timezone offset".to_string()))?;
            offset
                .from_local_datetime(&naive)
                .single()
                .ok_or_else(|| CoreError::InvalidConfig("ambiguous local time".to_string()))
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ScheduleSpec {
    Cron {
        expr: String,
        #[serde(default)]
        timezone: Option<String>,
    },
    Every {
        min_secs: u64,
        max_secs: u64,
        #[serde(default)]
        active_hours: Option<String>,
        #[serde(default)]
        timezone: Option<String>,
    },
    Window {
        start: String,
        end: String,
        #[serde(default)]
        days: Option<String>,
        #[serde(default)]
        timezone: Option<String>,
    },
}

pub fn is_within_active_hours(
    epoch_ms: i64,
    active_hours: &str,
    timezone: &ScheduleTimezone,
) -> Result<bool, CoreError> {
    let window = parse_time_window(active_hours)?;
    let datetime = timezone_datetime(epoch_ms, *timezone)?;
    let minute = u16::try_from(datetime.hour() * 60 + datetime.minute())
        .map_err(|_| CoreError::InvalidConfig("invalid local minute".to_string()))?;
    Ok(minute >= window.start_minute && minute < window.end_minute)
}

pub fn parse_days_mask(raw: &str) -> Result<[bool; 7], CoreError> {
    let mut mask = [false; 7];
    for item in raw.split(',') {
        let item = item.trim();
        if item.is_empty() {
            return Err(invalid_days(raw));
        }
        if item == "*" {
            mask = [true; 7];
            continue;
        }

        if let Some((start_raw, end_raw)) = item.split_once('-') {
            let start = parse_day_index(start_raw).ok_or_else(|| invalid_days(raw))?;
            let end = parse_day_index(end_raw).ok_or_else(|| invalid_days(raw))?;
            if start > end {
                return Err(invalid_days(raw));
            }
            for day in mask.iter_mut().take(end + 1).skip(start) {
                *day = true;
            }
        } else {
            let day = parse_day_index(item).ok_or_else(|| invalid_days(raw))?;
            mask[day] = true;
        }
    }

    if !mask.iter().any(|day| *day) {
        return Err(invalid_days(raw));
    }
    Ok(mask)
}

fn parse_day_index(raw: &str) -> Option<usize> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "sun" | "sunday" | "0" | "7" => Some(0),
        "mon" | "monday" | "1" => Some(1),
        "tue" | "tuesday" | "2" => Some(2),
        "wed" | "wednesday" | "3" => Some(3),
        "thu" | "thursday" | "4" => Some(4),
        "fri" | "friday" | "5" => Some(5),
        "sat" | "saturday" | "6" => Some(6),
        _ => None,
    }
}

fn invalid_days(raw: &str) -> CoreError {
    CoreError::InvalidConfig(format!(
        "invalid days '{raw}': use names or numbers such as mon-fri or 1-5"
    ))
}

pub fn next_spec_epoch_ms_with_seed(
    spec: &ScheduleSpec,
    after_ms: i64,
    rand_u64: u64,
) -> Result<i64, CoreError> {
    match spec {
        ScheduleSpec::Cron { expr, timezone } => match timezone.as_deref() {
            None => next_cron_epoch_ms(expr, after_ms),
            Some(raw) => match parse_timezone(raw)? {
                ScheduleTimezone::Utc => next_cron_epoch_ms(expr, after_ms),
                ScheduleTimezone::Local => {
                    let after = DateTime::from_timestamp_millis(after_ms)
                        .ok_or_else(|| {
                            CoreError::InvalidConfig(format!(
                                "invalid timestamp for cron: {after_ms}"
                            ))
                        })?
                        .with_timezone(&Local);
                    next_cron_epoch_ms_in(expr, &after)
                }
                ScheduleTimezone::FixedOffsetSecs(offset) => {
                    next_cron_epoch_ms_with_offset(expr, after_ms, offset)
                }
            },
        },
        ScheduleSpec::Every {
            min_secs,
            max_secs,
            active_hours,
            timezone,
        } => {
            let timezone = effective_timezone(timezone.as_deref())?;
            next_every_epoch_ms(
                *min_secs,
                *max_secs,
                active_hours.as_deref(),
                timezone,
                after_ms,
                rand_u64,
            )
        }
        ScheduleSpec::Window {
            start,
            end,
            days,
            timezone,
        } => {
            let timezone = effective_timezone(timezone.as_deref())?;
            next_window_epoch_ms(start, end, days.as_deref(), timezone, after_ms, rand_u64)
        }
    }
}

fn effective_timezone(raw: Option<&str>) -> Result<ScheduleTimezone, CoreError> {
    match raw {
        Some(raw) => parse_timezone(raw),
        None => Ok(ScheduleTimezone::Local),
    }
}

fn next_every_epoch_ms(
    min_secs: u64,
    max_secs: u64,
    active_hours: Option<&str>,
    timezone: ScheduleTimezone,
    after_ms: i64,
    rand_u64: u64,
) -> Result<i64, CoreError> {
    if min_secs == 0 || max_secs < min_secs {
        return Err(CoreError::InvalidConfig(
            "invalid every range: minimum must be > 0 and <= maximum".to_string(),
        ));
    }

    let span = max_secs - min_secs;
    let jitter_secs = if span == 0 { 0 } else { rand_u64 % (span + 1) };
    let delta_secs = min_secs.saturating_add(jitter_secs);
    let delta_ms = i64::try_from(delta_secs)
        .unwrap_or(i64::MAX)
        .saturating_mul(1_000);
    let candidate = after_ms.saturating_add(delta_ms);

    let Some(active_hours) = active_hours else {
        return Ok(candidate);
    };

    if is_within_active_hours(candidate, active_hours, &timezone)? {
        return Ok(candidate);
    }

    let window = parse_time_window(active_hours)?;
    let local = timezone_datetime(candidate, timezone)?;
    let minute = u16::try_from(local.hour() * 60 + local.minute())
        .map_err(|_| CoreError::InvalidConfig("invalid local minute".to_string()))?;
    let date = if minute < window.start_minute {
        local.date_naive()
    } else {
        local
            .date_naive()
            .succ_opt()
            .ok_or_else(|| CoreError::InvalidConfig("date overflow".to_string()))?
    };
    let start = local_datetime(timezone, date, window.start_minute)?.timestamp_millis();

    let jitter_max = (u64::from(window.end_minute - window.start_minute) * 60 / 4).min(900);
    let jitter = if jitter_max == 0 {
        0
    } else {
        rand_u64.rotate_right(17) % (jitter_max + 1)
    };
    Ok(start.saturating_add((jitter as i64).saturating_mul(1_000)))
}

fn next_window_epoch_ms(
    start: &str,
    end: &str,
    days: Option<&str>,
    timezone: ScheduleTimezone,
    after_ms: i64,
    rand_u64: u64,
) -> Result<i64, CoreError> {
    let window = parse_time_window(&format!("{}-{}", start.trim(), end.trim()))?;
    let mask = days.map(parse_days_mask).transpose()?;
    let after_local = timezone_datetime(after_ms, timezone)?;
    let base_date = after_local.date_naive();

    for offset in 0..=8u64 {
        let date = base_date
            .checked_add_days(Days::new(offset))
            .ok_or_else(|| CoreError::InvalidConfig("date overflow".to_string()))?;
        let weekday = date.weekday().num_days_from_sunday() as usize;
        if let Some(mask) = mask {
            if !mask[weekday] {
                continue;
            }
        }

        let window_start = local_datetime(timezone, date, window.start_minute)?.timestamp_millis();
        let window_end = local_datetime(timezone, date, window.end_minute)?.timestamp_millis();
        if window_end <= after_ms {
            continue;
        }

        let lower = window_start.max(after_ms.saturating_add(60_000));
        if lower >= window_end {
            continue;
        }

        let span = u64::try_from(window_end - lower)
            .map_err(|_| CoreError::InvalidConfig("invalid window span".to_string()))?;
        let jitter = rand_u64 % (span + 1);
        return Ok(lower.saturating_add(jitter as i64));
    }

    Err(CoreError::InvalidConfig(
        "no eligible scheduler window found".to_string(),
    ))
}

pub fn next_spec_epoch_ms(spec: &ScheduleSpec, after_ms: i64) -> Result<i64, CoreError> {
    next_spec_epoch_ms_with_seed(spec, after_ms, Ulid::new().0 as u64)
}

pub fn next_spec_epoch_ms_after_occurrence_with_seed(
    spec: &ScheduleSpec,
    after_ms: i64,
    occurrence_ms: i64,
    rand_u64: u64,
) -> Result<i64, CoreError> {
    match spec {
        ScheduleSpec::Window {
            start,
            end,
            days,
            timezone,
        } => {
            let timezone = effective_timezone(timezone.as_deref())?;
            let window = parse_time_window(&format!("{}-{}", start.trim(), end.trim()))?;
            let occurrence = timezone_datetime(occurrence_ms, timezone)?;
            let window_end = local_datetime(timezone, occurrence.date_naive(), window.end_minute)?
                .timestamp_millis();
            next_window_epoch_ms(
                start,
                end,
                days.as_deref(),
                timezone,
                window_end.max(after_ms),
                rand_u64,
            )
        }
        _ => next_spec_epoch_ms_with_seed(spec, after_ms, rand_u64),
    }
}

pub fn next_spec_epoch_ms_after_occurrence(
    spec: &ScheduleSpec,
    after_ms: i64,
    occurrence_ms: i64,
) -> Result<i64, CoreError> {
    next_spec_epoch_ms_after_occurrence_with_seed(
        spec,
        after_ms,
        occurrence_ms,
        Ulid::new().0 as u64,
    )
}

pub fn next_schedule_epoch_ms(
    cron_expr: Option<&str>,
    spec_json: Option<&str>,
    after_ms: i64,
) -> Result<i64, CoreError> {
    if let Some(spec_json) = spec_json {
        let spec: ScheduleSpec = serde_json::from_str(spec_json)
            .map_err(|error| CoreError::InvalidConfig(format!("invalid schedule spec: {error}")))?;
        next_spec_epoch_ms(&spec, after_ms)
    } else if let Some(cron_expr) = cron_expr {
        next_cron_epoch_ms(cron_expr, after_ms)
    } else {
        Err(CoreError::InvalidConfig(
            "schedule has no cron_expr or spec_json".to_string(),
        ))
    }
}

pub fn next_schedule_epoch_ms_after_occurrence(
    cron_expr: Option<&str>,
    spec_json: Option<&str>,
    after_ms: i64,
    occurrence_ms: i64,
) -> Result<i64, CoreError> {
    if let Some(spec_json) = spec_json {
        let spec: ScheduleSpec = serde_json::from_str(spec_json)
            .map_err(|error| CoreError::InvalidConfig(format!("invalid schedule spec: {error}")))?;
        next_spec_epoch_ms_after_occurrence(&spec, after_ms, occurrence_ms)
    } else if let Some(cron_expr) = cron_expr {
        next_cron_epoch_ms(cron_expr, after_ms)
    } else {
        Err(CoreError::InvalidConfig(
            "schedule has no cron_expr or spec_json".to_string(),
        ))
    }
}

pub fn parse_at_epoch_ms(
    raw: &str,
    now_ms: i64,
    timezone: &ScheduleTimezone,
) -> Result<i64, CoreError> {
    let trimmed = raw.trim();
    if let Ok(datetime) = DateTime::parse_from_rfc3339(trimmed) {
        let timestamp = datetime.timestamp_millis();
        if timestamp <= now_ms {
            return Err(past_timestamp(raw));
        }
        return Ok(timestamp);
    }

    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("tomorrow ") {
        let time_raw = &trimmed[9..];
        let minute = parse_clock_minute(time_raw)?;
        let local = timezone_datetime(now_ms, *timezone)?;
        let date = local
            .date_naive()
            .succ_opt()
            .ok_or_else(|| CoreError::InvalidConfig("date overflow".to_string()))?;
        let timestamp = local_datetime(*timezone, date, minute)?.timestamp_millis();
        if timestamp <= now_ms {
            return Err(past_timestamp(raw));
        }
        return Ok(timestamp);
    }

    if let Some((date_raw, time_raw)) = trimmed.split_once(' ') {
        if let Ok(date) = NaiveDate::parse_from_str(date_raw, "%Y-%m-%d") {
            let minute = parse_clock_minute(time_raw)?;
            let timestamp = local_datetime(*timezone, date, minute)?.timestamp_millis();
            if timestamp <= now_ms {
                return Err(past_timestamp(raw));
            }
            return Ok(timestamp);
        }
    }

    let minute = parse_clock_minute(trimmed)?;
    let local = timezone_datetime(now_ms, *timezone)?;
    let today = local.date_naive();
    let today_timestamp = local_datetime(*timezone, today, minute)?.timestamp_millis();
    if today_timestamp > now_ms {
        return Ok(today_timestamp);
    }

    let tomorrow = today
        .succ_opt()
        .ok_or_else(|| CoreError::InvalidConfig("date overflow".to_string()))?;
    Ok(local_datetime(*timezone, tomorrow, minute)?.timestamp_millis())
}

fn past_timestamp(raw: &str) -> CoreError {
    CoreError::InvalidConfig(format!("timestamp '{raw}' is not in the future"))
}

pub fn parse_between_epoch_ms_with_seed(
    raw: &str,
    now_ms: i64,
    timezone: &ScheduleTimezone,
    rand_u64: u64,
) -> Result<i64, CoreError> {
    let (start, end) = split_window_parts(raw)?;
    let spec = ScheduleSpec::Window {
        start: start.trim().to_string(),
        end: end.trim().to_string(),
        days: None,
        timezone: timezone_string(*timezone),
    };
    next_spec_epoch_ms_with_seed(&spec, now_ms, rand_u64)
}

pub fn parse_between_epoch_ms(
    raw: &str,
    now_ms: i64,
    timezone: &ScheduleTimezone,
) -> Result<i64, CoreError> {
    parse_between_epoch_ms_with_seed(raw, now_ms, timezone, Ulid::new().0 as u64)
}

fn split_window_parts(raw: &str) -> Result<(&str, &str), CoreError> {
    if let Some(parts) = raw.split_once("..") {
        return Ok(parts);
    }
    if let Some(parts) = raw.split_once('-') {
        return Ok(parts);
    }
    Err(invalid_time_window(raw))
}

pub fn format_local_timestamp(epoch_ms: i64, now_ms: i64, timezone: &ScheduleTimezone) -> String {
    let Ok(local) = timezone_datetime(epoch_ms, *timezone) else {
        return "invalid timestamp".to_string();
    };
    let stamp = local.format("%Y-%m-%d %H:%M %:z").to_string();
    if epoch_ms <= now_ms {
        return format!("{stamp} (due)");
    }

    let delta_ms = epoch_ms - now_ms;
    if delta_ms < 60_000 {
        format!("{stamp} (in <1m)")
    } else if delta_ms < 3_600_000 {
        format!("{stamp} (in {}m)", delta_ms / 60_000)
    } else {
        format!(
            "{stamp} (in {}h{}m)",
            delta_ms / 3_600_000,
            (delta_ms % 3_600_000) / 60_000
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const AFTER: i64 = 1_704_067_200_000;

    fn rfc3339(raw: &str) -> i64 {
        DateTime::parse_from_rfc3339(raw)
            .expect("valid timestamp")
            .timestamp_millis()
    }

    #[test]
    fn parses_simple_and_composite_durations() {
        assert_eq!(parse_duration_secs("30s").expect("30s"), 30);
        assert_eq!(parse_duration_secs("15m").expect("15m"), 900);
        assert_eq!(parse_duration_secs("24h").expect("24h"), 86_400);
        assert_eq!(parse_duration_secs("7d").expect("7d"), 604_800);
        assert_eq!(parse_duration_secs(" 1h ").expect("with spaces"), 3_600);
        assert_eq!(parse_duration_secs("1h30m").expect("1h30m"), 5_400);
        assert_eq!(parse_duration_secs("13h19m").expect("13h19m"), 47_940);
        assert_eq!(parse_duration_secs("2d4h30m").expect("2d4h30m"), 189_000);
        assert_eq!(parse_duration_secs("1m30s").expect("1m30s"), 90);
    }

    #[test]
    fn rejects_invalid_or_overflowing_durations() {
        for invalid in [
            "", "   ", "0s", "0m", "-5s", "10", "10x", "1.5h", "abc", "1h1h", "1h30", "h30m",
            "1h 30m",
        ] {
            let result = parse_duration_secs(invalid);
            assert!(
                matches!(result, Err(CoreError::InvalidConfig(_))),
                "duration '{invalid}' should be rejected"
            );
        }

        let overflow = format!("{}m", u64::MAX);
        assert!(matches!(
            parse_duration_secs(&overflow),
            Err(CoreError::InvalidConfig(_))
        ));
    }

    #[test]
    fn parses_duration_ranges() {
        assert_eq!(
            parse_duration_range_secs("45m..90m").expect("range"),
            (2_700, 5_400)
        );
        assert_eq!(
            parse_duration_range_secs("1h").expect("single duration"),
            (3_600, 3_600)
        );
        assert!(parse_duration_range_secs("90m..45m").is_err());
        assert!(parse_duration_range_secs("0m..45m").is_err());
    }

    #[test]
    fn parses_time_windows() {
        assert_eq!(
            parse_time_window("09:00-17:00").expect("window"),
            TimeWindow {
                start_minute: 540,
                end_minute: 1_020
            }
        );
        assert_eq!(
            parse_time_window("09:00..17:00").expect("window"),
            TimeWindow {
                start_minute: 540,
                end_minute: 1_020
            }
        );
        for invalid in [
            "17:00-09:00",
            "09:00-09:00",
            "24:00-25:00",
            "09:60-10:00",
            "bad",
        ] {
            assert!(parse_time_window(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn local_timezone_uses_the_offset_at_the_target_instant() {
        for raw in ["2026-01-15T12:00:00Z", "2026-07-15T12:00:00Z"] {
            let epoch_ms = rfc3339(raw);
            let local = timezone_datetime(epoch_ms, ScheduleTimezone::Local).expect("local time");
            let expected = DateTime::from_timestamp_millis(epoch_ms)
                .expect("timestamp")
                .with_timezone(&Local);
            assert_eq!(local.offset(), expected.offset());
        }
    }

    #[test]
    fn parses_timezones() {
        assert_eq!(
            parse_timezone("local").expect("local"),
            ScheduleTimezone::Local
        );
        assert_eq!(parse_timezone("UTC").expect("utc"), ScheduleTimezone::Utc);
        assert_eq!(
            parse_timezone("-03:00").expect("offset"),
            ScheduleTimezone::FixedOffsetSecs(-10_800)
        );
        assert_eq!(
            parse_timezone("+05:30").expect("offset"),
            ScheduleTimezone::FixedOffsetSecs(19_800)
        );
        assert_eq!(
            parse_timezone("+14:00").expect("max offset"),
            ScheduleTimezone::FixedOffsetSecs(50_400)
        );
        assert_eq!(
            parse_timezone("-12:00").expect("min offset"),
            ScheduleTimezone::FixedOffsetSecs(-43_200)
        );
        for invalid in ["+14:30", "-12:30", "03:00", "+3:00", "utc+1", "+25:00"] {
            assert!(parse_timezone(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn checks_active_hours() {
        let timezone = ScheduleTimezone::Utc;
        assert!(
            is_within_active_hours(rfc3339("2026-12-14T09:00:00Z"), "09:00-17:00", &timezone)
                .expect("inside")
        );
        assert!(
            !is_within_active_hours(rfc3339("2026-12-14T17:00:00Z"), "09:00-17:00", &timezone)
                .expect("outside")
        );
    }

    #[test]
    fn parses_days_masks() {
        assert_eq!(
            parse_days_mask("mon-fri").expect("weekdays"),
            [false, true, true, true, true, true, false]
        );
        assert_eq!(
            parse_days_mask("sat,sun").expect("weekend"),
            [true, false, false, false, false, false, true]
        );
        assert_eq!(
            parse_days_mask("1-5").expect("numeric weekdays"),
            [false, true, true, true, true, true, false]
        );
        assert_eq!(
            parse_days_mask("0,6").expect("numeric weekend"),
            [true, false, false, false, false, false, true]
        );
        for invalid in ["", "funday", "fri-mon", "1-8"] {
            assert!(parse_days_mask(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn utc_start_of_day_truncates_to_midnight() {
        const DAY_MS: i64 = 86_400_000;

        assert_eq!(utc_start_of_day_ms(0), 0);
        assert_eq!(utc_start_of_day_ms(DAY_MS - 1), 0);
        assert_eq!(utc_start_of_day_ms(DAY_MS), DAY_MS);
        assert_eq!(
            utc_start_of_day_ms(AFTER + 13 * 60 * 60 * 1_000 + 45_000),
            AFTER
        );
        assert_eq!(utc_start_of_day_ms(-1), -DAY_MS);
    }

    #[test]
    fn five_field_cron_uses_next_five_minute_slot() {
        let next = next_cron_epoch_ms("*/5 * * * *", AFTER).expect("valid cron");

        assert_eq!(next, AFTER + 5 * 60 * 1_000);
    }

    #[test]
    fn five_field_cron_maps_unix_day_of_week() {
        let monday_9am = AFTER + 9 * 60 * 60 * 1_000;
        assert_eq!(
            next_cron_epoch_ms("0 9 * * 1", AFTER).expect("Monday"),
            monday_9am
        );

        let sunday_9am = AFTER + 6 * 24 * 60 * 60 * 1_000 + 9 * 60 * 60 * 1_000;
        assert_eq!(
            next_cron_epoch_ms("0 9 * * 0", AFTER).expect("Sunday 0"),
            sunday_9am
        );
        assert_eq!(
            next_cron_epoch_ms("0 9 * * 7", AFTER).expect("Sunday 7"),
            sunday_9am
        );
    }

    #[test]
    fn five_field_cron_weekdays_start_after_friday() {
        let friday_10am = AFTER + 4 * 24 * 60 * 60 * 1_000 + 10 * 60 * 60 * 1_000;
        let monday_9am = AFTER + 7 * 24 * 60 * 60 * 1_000 + 9 * 60 * 60 * 1_000;

        assert_eq!(
            next_cron_epoch_ms("0 9 * * 1-5", friday_10am).expect("weekdays"),
            monday_9am
        );
    }

    #[test]
    fn five_field_cron_with_dom_and_dow_restricted_uses_unix_or_semantics() {
        let sunday = rfc3339("2026-12-13T00:00:00Z");
        let monday = rfc3339("2026-12-14T09:00:00Z");

        assert_eq!(
            next_cron_epoch_ms("0 9 1 * 1", sunday).expect("valid cron"),
            monday
        );
    }

    #[test]
    fn five_field_cron_star_step_dom_stays_and_with_dow() {
        let sunday = rfc3339("2026-12-13T00:00:00Z");
        let monday_odd_day = rfc3339("2026-12-21T09:00:00Z");

        assert_eq!(
            next_cron_epoch_ms("0 9 */2 * 1", sunday).expect("valid cron"),
            monday_odd_day
        );
    }

    #[test]
    fn five_field_cron_with_only_dom_restricted_waits_for_that_day() {
        let january_second = AFTER + 24 * 60 * 60 * 1_000;
        let february_first_9am = AFTER + 31 * 24 * 60 * 60 * 1_000 + 9 * 60 * 60 * 1_000;

        assert_eq!(
            next_cron_epoch_ms("0 9 1 * *", january_second).expect("valid cron"),
            february_first_9am
        );
    }

    #[test]
    fn five_field_cron_star_step_uses_unix_days() {
        let tuesday_9am = AFTER + 24 * 60 * 60 * 1_000 + 9 * 60 * 60 * 1_000;

        assert_eq!(
            next_cron_epoch_ms("0 9 * * */2", AFTER).expect("step"),
            tuesday_9am
        );
    }

    #[test]
    fn five_field_cron_rejects_invalid_day_of_week() {
        assert!(matches!(
            next_cron_epoch_ms("0 9 * * 8", AFTER),
            Err(CoreError::InvalidConfig(_))
        ));
    }

    #[test]
    fn converts_unix_dow_values_to_cron_dow() {
        assert_eq!(convert_unix_dow_field("*").expect("*"), "*");
        assert_eq!(convert_unix_dow_field("MON-FRI").expect("name"), "MON-FRI");
        assert_eq!(convert_unix_dow_field("0").expect("0"), "1");
        assert_eq!(convert_unix_dow_field("1").expect("1"), "2");
        assert_eq!(convert_unix_dow_field("7").expect("7"), "1");
        assert_eq!(convert_unix_dow_field("1-5").expect("1-5"), "2,3,4,5,6");
        assert_eq!(convert_unix_dow_field("*/2").expect("*/2"), "1,3,5,7");
        assert_eq!(convert_unix_dow_field("1/2").expect("1/2"), "2,4,6");
        assert_eq!(convert_unix_dow_field("7/2").expect("7/2"), "1");
        assert!(convert_unix_dow_field("8").is_err());
        assert!(convert_unix_dow_field("5-3").is_err());
        assert!(convert_unix_dow_field("1/0").is_err());
    }

    #[test]
    fn six_field_cron_is_strictly_after_the_reference() {
        let noon = AFTER + 12 * 60 * 60 * 1_000;

        let next = next_cron_epoch_ms("0 0 12 * * *", noon).expect("valid cron");

        assert_eq!(next, noon + 24 * 60 * 60 * 1_000);
    }

    #[test]
    fn seven_field_cron_without_future_occurrence_is_rejected() {
        let result = next_cron_epoch_ms("0 0 0 1 1 * 2020", AFTER);

        assert!(matches!(result, Err(CoreError::InvalidConfig(_))));
    }

    #[test]
    fn invalid_cron_expressions_are_rejected() {
        for invalid in ["", "not a cron", "1 2 3", "61 * * * *", "* * *"] {
            let result = next_cron_epoch_ms(invalid, AFTER);
            assert!(
                matches!(result, Err(CoreError::InvalidConfig(_))),
                "cron '{invalid}' should be rejected"
            );
        }
    }

    #[test]
    fn cron_specs_respect_timezones_and_default_to_utc() {
        let after = rfc3339("2026-12-14T00:00:00Z");
        let utc_spec = ScheduleSpec::Cron {
            expr: "0 9 * * *".to_string(),
            timezone: None,
        };
        assert_eq!(
            next_spec_epoch_ms_with_seed(&utc_spec, after, 0).expect("utc cron"),
            rfc3339("2026-12-14T09:00:00Z")
        );

        let offset_spec = ScheduleSpec::Cron {
            expr: "0 9 * * *".to_string(),
            timezone: Some("-03:00".to_string()),
        };
        assert_eq!(
            next_spec_epoch_ms_with_seed(&offset_spec, after, 0).expect("offset cron"),
            rfc3339("2026-12-14T12:00:00Z")
        );
    }

    #[test]
    fn every_specs_use_the_seed_and_active_hours() {
        let after = rfc3339("2026-12-14T03:00:00Z");
        let fixed = ScheduleSpec::Every {
            min_secs: 60,
            max_secs: 60,
            active_hours: None,
            timezone: Some("utc".to_string()),
        };
        assert_eq!(
            next_spec_epoch_ms_with_seed(&fixed, after, 0).expect("fixed every"),
            after + 60_000
        );

        let active = ScheduleSpec::Every {
            min_secs: 60,
            max_secs: 60,
            active_hours: Some("09:00-17:00".to_string()),
            timezone: Some("utc".to_string()),
        };
        assert_eq!(
            next_spec_epoch_ms_with_seed(&active, after, 0).expect("active every"),
            rfc3339("2026-12-14T09:00:00Z")
        );
    }

    #[test]
    fn window_specs_respect_days_and_skip_when_too_late() {
        let after = rfc3339("2026-12-14T08:00:00Z");
        let spec = ScheduleSpec::Window {
            start: "09:00".to_string(),
            end: "17:00".to_string(),
            days: Some("mon-fri".to_string()),
            timezone: Some("utc".to_string()),
        };
        assert_eq!(
            next_spec_epoch_ms_with_seed(&spec, after, 0).expect("window"),
            rfc3339("2026-12-14T09:00:00Z")
        );

        let saturday = ScheduleSpec::Window {
            start: "09:00".to_string(),
            end: "17:00".to_string(),
            days: Some("sat".to_string()),
            timezone: Some("utc".to_string()),
        };
        assert_eq!(
            next_spec_epoch_ms_with_seed(&saturday, after, 0).expect("saturday window"),
            rfc3339("2026-12-19T09:00:00Z")
        );

        let late = rfc3339("2026-12-14T16:59:30Z");
        assert_eq!(
            next_spec_epoch_ms_with_seed(&spec, late, 0).expect("next day window"),
            rfc3339("2026-12-15T09:00:00Z")
        );
    }

    #[test]
    fn window_specs_fire_once_per_day_even_when_created_mid_window() {
        let after = rfc3339("2026-12-14T09:30:00Z");
        let spec = ScheduleSpec::Window {
            start: "09:00".to_string(),
            end: "11:30".to_string(),
            days: None,
            timezone: Some("utc".to_string()),
        };

        let occurrence = next_spec_epoch_ms_with_seed(&spec, after, 0).expect("mid-window run");
        assert_eq!(occurrence, rfc3339("2026-12-14T09:31:00Z"));

        assert_eq!(
            next_spec_epoch_ms_after_occurrence_with_seed(&spec, occurrence, occurrence, 0)
                .expect("next day"),
            rfc3339("2026-12-15T09:00:00Z")
        );

        let late_occurrence = rfc3339("2026-12-07T09:00:00Z");
        let friday_morning = rfc3339("2026-12-11T10:00:00Z");
        assert_eq!(
            next_spec_epoch_ms_after_occurrence_with_seed(
                &spec,
                friday_morning,
                late_occurrence,
                0
            )
            .expect("catch up without past runs"),
            rfc3339("2026-12-11T10:01:00Z")
        );
    }

    #[test]
    fn schedule_dispatch_prefers_spec_json() {
        let after = rfc3339("2026-12-14T00:00:00Z");
        let spec = serde_json::to_string(&ScheduleSpec::Cron {
            expr: "0 9 * * *".to_string(),
            timezone: Some("utc".to_string()),
        })
        .expect("serialize spec");
        assert_eq!(
            next_schedule_epoch_ms(Some("0 10 * * *"), Some(&spec), after).expect("spec wins"),
            rfc3339("2026-12-14T09:00:00Z")
        );
        assert_eq!(
            next_schedule_epoch_ms(Some("0 10 * * *"), None, after).expect("cron fallback"),
            rfc3339("2026-12-14T10:00:00Z")
        );
        assert!(next_schedule_epoch_ms(None, None, after).is_err());
    }

    #[test]
    fn parses_at_timestamps_in_all_supported_forms() {
        let now = rfc3339("2026-12-14T12:00:00Z");
        let timezone = ScheduleTimezone::FixedOffsetSecs(-10_800);

        assert_eq!(
            parse_at_epoch_ms("2026-12-14T10:00:00-03:00", now, &timezone).expect("rfc3339"),
            rfc3339("2026-12-14T13:00:00Z")
        );
        assert_eq!(
            parse_at_epoch_ms("2026-12-15 09:30", now, &timezone).expect("date and time"),
            rfc3339("2026-12-15T12:30:00Z")
        );
        assert_eq!(
            parse_at_epoch_ms("tomorrow 09:30", now, &timezone).expect("tomorrow"),
            rfc3339("2026-12-15T12:30:00Z")
        );
        assert_eq!(
            parse_at_epoch_ms("13:00", now, &timezone).expect("today"),
            rfc3339("2026-12-14T16:00:00Z")
        );
        assert_eq!(
            parse_at_epoch_ms("09:00", now, &timezone).expect("tomorrow time"),
            rfc3339("2026-12-15T12:00:00Z")
        );
        assert!(parse_at_epoch_ms("2026-12-14T09:00:00-03:00", now, &timezone).is_err());
        assert!(parse_at_epoch_ms("2026-12-13 09:00", now, &timezone).is_err());
    }

    #[test]
    fn parses_between_as_a_window() {
        let now = rfc3339("2026-12-14T08:00:00Z");
        let timezone = ScheduleTimezone::Utc;
        assert_eq!(
            parse_between_epoch_ms_with_seed("09:00..17:00", now, &timezone, 0).expect("between"),
            rfc3339("2026-12-14T09:00:00Z")
        );
        assert_eq!(
            parse_between_epoch_ms_with_seed("09:00-17:00", now, &timezone, 0)
                .expect("between dash"),
            rfc3339("2026-12-14T09:00:00Z")
        );
    }

    #[test]
    fn formats_local_timestamps_with_human_deltas() {
        let now = rfc3339("2026-12-14T14:00:00Z");
        let timezone = ScheduleTimezone::FixedOffsetSecs(-10_800);
        assert_eq!(
            format_local_timestamp(rfc3339("2026-12-14T15:30:00Z"), now, &timezone),
            "2026-12-14 12:30 -03:00 (in 1h30m)"
        );
        assert_eq!(
            format_local_timestamp(rfc3339("2026-12-14T14:30:00Z"), now, &timezone),
            "2026-12-14 11:30 -03:00 (in 30m)"
        );
        assert_eq!(
            format_local_timestamp(rfc3339("2026-12-14T14:00:30Z"), now, &timezone),
            "2026-12-14 11:00 -03:00 (in <1m)"
        );
        assert_eq!(
            format_local_timestamp(rfc3339("2026-12-14T13:00:00Z"), now, &timezone),
            "2026-12-14 10:00 -03:00 (due)"
        );
    }
}
