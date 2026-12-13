//! Kairo time and scheduling: human-readable durations and UTC cron.

use std::str::FromStr;

use chrono::DateTime;
use cron::Schedule;

use crate::error::CoreError;

pub fn parse_duration_secs(raw: &str) -> Result<u64, CoreError> {
    let trimmed = raw.trim();
    let suffix = trimmed
        .chars()
        .last()
        .ok_or_else(|| CoreError::InvalidConfig("empty duration".to_string()))?;
    let amount_text = &trimmed[..trimmed.len() - suffix.len_utf8()];

    let multiplier = match suffix {
        's' => 1,
        'm' => 60,
        'h' => 3_600,
        'd' => 86_400,
        _ => {
            return Err(CoreError::InvalidConfig(format!(
                "invalid duration '{raw}': use an s, m, h, or d suffix"
            )));
        }
    };

    let amount: u64 = amount_text.parse().map_err(|_| {
        CoreError::InvalidConfig(format!("invalid duration '{raw}': non-numeric value"))
    })?;

    if amount == 0 {
        return Err(CoreError::InvalidConfig(
            "duration must be greater than zero".to_string(),
        ));
    }

    amount
        .checked_mul(multiplier)
        .ok_or_else(|| CoreError::InvalidConfig(format!("duration '{raw}' exceeds the u64 limit")))
}

/// UTC timestamp of `00:00:00.000` for the day containing `now_ms`.
///
/// Uses integer arithmetic with `div_euclid`, so timestamps before the epoch
/// also fall at the start of their day.
pub fn utc_start_of_day_ms(now_ms: i64) -> i64 {
    const DAY_MS: i64 = 86_400_000;
    now_ms.div_euclid(DAY_MS) * DAY_MS
}

/// Computes the next cron instant strictly after `after_ms`.
///
/// Accepts 5-field expressions (`min hour dom month dow`) and 6/7-field
/// expressions in the `cron` crate format (`sec min hour dom month dow [year]`).
pub fn next_cron_epoch_ms(expr: &str, after_ms: i64) -> Result<i64, CoreError> {
    let fields: Vec<&str> = expr.split_whitespace().collect();
    let candidates: Vec<String> = match fields.len() {
        5 => {
            let dow = convert_unix_dow_field(fields[4])?;
            // Unix semantics: DOM and DOW are ORed only when both are
            // restricted; a field starting with `*` counts as unrestricted.
            if !fields[2].starts_with('*') && !fields[4].starts_with('*') {
                vec![
                    format!(
                        "0 {} {} {} {} *",
                        fields[0], fields[1], fields[2], fields[3]
                    ),
                    format!("0 {} {} * {} {}", fields[0], fields[1], fields[3], dow),
                ]
            } else {
                vec![format!(
                    "0 {} {} {} {} {}",
                    fields[0], fields[1], fields[2], fields[3], dow
                )]
            }
        }
        6 | 7 => vec![fields.join(" ")],
        _ => {
            return Err(CoreError::InvalidConfig(format!(
                "invalid cron expression '{expr}': expected 5, 6, or 7 fields"
            )));
        }
    };

    let after = DateTime::from_timestamp_millis(after_ms).ok_or_else(|| {
        CoreError::InvalidConfig(format!("invalid timestamp for cron: {after_ms}"))
    })?;

    let mut next: Option<i64> = None;
    for candidate in candidates {
        let schedule = Schedule::from_str(&candidate).map_err(|error| {
            CoreError::InvalidConfig(format!("invalid cron expression '{expr}': {error}"))
        })?;
        if let Some(occurrence) = schedule.after(&after).next() {
            let timestamp = occurrence.timestamp_millis();
            next = Some(next.map_or(timestamp, |current| current.min(timestamp)));
        }
    }

    next.ok_or_else(|| {
        CoreError::InvalidConfig(format!("cron expression has no next occurrence: '{expr}'"))
    })
}

/// Converts the Unix day-of-week field (0/7 = Sunday) to the `cron` crate
/// (1 = Sunday ... 7 = Saturday).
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

#[cfg(test)]
mod tests {
    use super::*;

    const AFTER: i64 = 1_704_067_200_000; // 2024-01-01T00:00:00Z

    #[test]
    fn parses_duration_suffixes() {
        assert_eq!(parse_duration_secs("30s").expect("30s"), 30);
        assert_eq!(parse_duration_secs("15m").expect("15m"), 900);
        assert_eq!(parse_duration_secs("24h").expect("24h"), 86_400);
        assert_eq!(parse_duration_secs("7d").expect("7d"), 604_800);
        assert_eq!(parse_duration_secs(" 1h ").expect("with spaces"), 3_600);
    }

    #[test]
    fn rejects_invalid_or_overflowing_durations() {
        for invalid in ["", "   ", "0s", "0m", "-5s", "10", "10x", "1.5h", "abc"] {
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
    fn utc_start_of_day_truncates_to_midnight() {
        const DAY_MS: i64 = 86_400_000;

        assert_eq!(utc_start_of_day_ms(0), 0);
        assert_eq!(utc_start_of_day_ms(DAY_MS - 1), 0);
        assert_eq!(utc_start_of_day_ms(DAY_MS), DAY_MS);
        assert_eq!(
            utc_start_of_day_ms(AFTER + 13 * 60 * 60 * 1_000 + 45_000),
            AFTER
        );
        assert_eq!(
            utc_start_of_day_ms(-1),
            -DAY_MS,
            "timestamps before the epoch use floor, not truncation to zero"
        );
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
        let sunday = DateTime::parse_from_rfc3339("2026-12-13T00:00:00Z")
            .expect("reference date")
            .timestamp_millis();
        let monday = DateTime::parse_from_rfc3339("2026-12-14T09:00:00Z")
            .expect("next Monday at 9am")
            .timestamp_millis();

        assert_eq!(
            next_cron_epoch_ms("0 9 1 * 1", sunday).expect("valid cron"),
            monday,
            "restricted DOM and DOW fire on the first match, not on the intersection"
        );
    }

    #[test]
    fn five_field_cron_star_step_dom_stays_and_with_dow() {
        let sunday = DateTime::parse_from_rfc3339("2026-12-13T00:00:00Z")
            .expect("reference date")
            .timestamp_millis();
        let monday_odd_day = DateTime::parse_from_rfc3339("2026-12-21T09:00:00Z")
            .expect("Monday on an odd day")
            .timestamp_millis();

        assert_eq!(
            next_cron_epoch_ms("0 9 */2 * 1", sunday).expect("valid cron"),
            monday_odd_day,
            "DOM with a step starting with '*' is unrestricted and must be ANDed with DOW"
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
}
