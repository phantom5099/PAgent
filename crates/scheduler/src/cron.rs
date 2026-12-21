//! 将五段 UTC Cron 解析为各字段的位集合，巡检时按分钟匹配。

use std::fmt;

use serde::{Deserialize, Serialize, Serializer};

use crate::error::SchedulerError;

/// 按分、时、日、月、星期排列的 UTC 计划。字段可使用数字、范围、通配符、正步长和逗号列表。
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub struct CronExpr {
    raw: String,
    minutes: u64,
    hours: u32,
    days_of_month: u32,
    months: u16,
    days_of_week: u8,
    day_of_month_restricted: bool,
    weekday_restricted: bool,
}

impl CronExpr {
    /// 合并字段之间的空白，星期日可写 `0` 或 `7`。字段数、数值范围或步长非法时返回 [`SchedulerError::InvalidCron`]。
    pub fn parse(raw: &str) -> Result<Self, SchedulerError> {
        let normalized = raw.split_whitespace().collect::<Vec<_>>().join(" ");
        let parts: Vec<&str> = normalized.split(' ').collect();
        if parts.len() != 5 || normalized.is_empty() {
            return Err(SchedulerError::InvalidCron {
                expr: raw.to_owned(),
                reason: "expected exactly 5 whitespace-separated fields (min hour dom month dow)"
                    .to_owned(),
            });
        }
        let day_of_month_field = parts.get(2).copied().unwrap_or("");
        let weekday_field = parts.get(4).copied().unwrap_or("");
        let day_of_month_restricted = day_of_month_field != "*";
        let weekday_restricted = weekday_field != "*";

        let minutes = parse_field_mask(
            parts.first().copied().unwrap_or(""),
            FieldBounds::standard(0, 59),
            raw,
        )?;
        let hours_mask = parse_field_mask(
            parts.get(1).copied().unwrap_or(""),
            FieldBounds::standard(0, 23),
            raw,
        )?;
        let day_of_month_mask =
            parse_field_mask(day_of_month_field, FieldBounds::standard(1, 31), raw)?;
        let months_mask = parse_field_mask(
            parts.get(3).copied().unwrap_or(""),
            FieldBounds::standard(1, 12),
            raw,
        )?;
        let weekday_mask = parse_field_mask(weekday_field, FieldBounds::day_of_week(), raw)?;

        Ok(Self {
            raw: normalized,
            minutes,
            hours: u32::try_from(hours_mask).unwrap_or(0),
            days_of_month: u32::try_from(day_of_month_mask).unwrap_or(0),
            months: u16::try_from(months_mask).unwrap_or(0),
            days_of_week: u8::try_from(weekday_mask).unwrap_or(0),
            day_of_month_restricted,
            weekday_restricted,
        })
    }

    /// 返回规范化后的表达式文本。
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.raw
    }

    /// 判断 Unix 秒时间戳所在的 UTC 分钟是否匹配。日和星期都不是单独的 `*` 时，任一命中即可。
    ///
    /// ```
    /// use scheduler::CronExpr;
    ///
    /// # fn main() -> Result<(), scheduler::SchedulerError> {
    /// let schedule = CronExpr::parse("0 0 1 * 1")?;
    /// // 1970 年 1 月 1 日是星期四，5 日是星期一，两天的零点都匹配。
    /// assert!(schedule.matches_utc(0));
    /// assert!(schedule.matches_utc(4 * 86_400));
    /// assert!(!schedule.matches_utc(86_400));
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn matches_utc(&self, unix_secs: u64) -> bool {
        let utc = decompose_utc(unix_secs);
        let min_ok = (self.minutes & (1u64 << utc.minute)) != 0;
        let hour_ok = (self.hours & (1u32 << utc.hour)) != 0;
        let month_ok = (self.months & (1u16 << utc.month)) != 0;
        let day_ok = (self.days_of_month & (1u32 << utc.day)) != 0;
        let weekday_ok = (self.days_of_week & (1u8 << utc.weekday)) != 0;
        let date_ok = if self.day_of_month_restricted && self.weekday_restricted {
            day_ok || weekday_ok
        } else {
            day_ok && weekday_ok
        };
        min_ok && hour_ok && month_ok && date_ok
    }
}

impl Serialize for CronExpr {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.raw)
    }
}

impl fmt::Display for CronExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.raw)
    }
}

impl TryFrom<String> for CronExpr {
    type Error = SchedulerError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)
    }
}

#[derive(Clone, Copy)]
struct FieldBounds {
    min: u32,
    natural_max: u32,
    explicit_max: u32,
    fold_seven_to_zero: bool,
}

impl FieldBounds {
    const fn standard(min: u32, max: u32) -> Self {
        Self {
            min,
            natural_max: max,
            explicit_max: max,
            fold_seven_to_zero: false,
        }
    }

    /// 星期字段自然上界为 6（确保 `*` 与 `1/2` 等开放步长不误将 7 折返周日），显式单值/区间终点仍接受 7 作为周日别名。
    const fn day_of_week() -> Self {
        Self {
            min: 0,
            natural_max: 6,
            explicit_max: 7,
            fold_seven_to_zero: true,
        }
    }
}

fn parse_field_mask(
    field: &str,
    bounds: FieldBounds,
    full_expr: &str,
) -> Result<u64, SchedulerError> {
    if field.is_empty() {
        return Err(SchedulerError::InvalidCron {
            expr: full_expr.to_owned(),
            reason: "empty cron field".to_owned(),
        });
    }
    let mut mask = 0u64;
    for item in field.split(',') {
        mask |= parse_single_item(item, bounds, full_expr)?;
    }
    if mask == 0 {
        return Err(SchedulerError::InvalidCron {
            expr: full_expr.to_owned(),
            reason: format!("cron field '{field}' matched no values"),
        });
    }
    Ok(mask)
}

fn parse_single_item(
    item: &str,
    bounds: FieldBounds,
    full_expr: &str,
) -> Result<u64, SchedulerError> {
    let (range_part, step) = if let Some((left, right)) = item.split_once('/') {
        let step_val = parse_strict_u32(right, full_expr)?;
        if step_val == 0 {
            return Err(SchedulerError::InvalidCron {
                expr: full_expr.to_owned(),
                reason: format!("step must be > 0 in '{item}'"),
            });
        }
        (left, step_val)
    } else {
        (item, 1u32)
    };

    let (start, end) = if range_part == "*" {
        (bounds.min, bounds.natural_max)
    } else if let Some((a_str, b_str)) = range_part.split_once('-') {
        let a = parse_num(a_str, bounds.min, bounds.explicit_max, full_expr)?;
        let b = parse_num(b_str, bounds.min, bounds.explicit_max, full_expr)?;
        if a > b {
            return Err(SchedulerError::InvalidCron {
                expr: full_expr.to_owned(),
                reason: format!("range start {a} exceeds end {b} in '{item}'"),
            });
        }
        (a, b)
    } else {
        let n = parse_num(range_part, bounds.min, bounds.explicit_max, full_expr)?;
        if item.contains('/') {
            let start_norm = if bounds.fold_seven_to_zero && n == 7 {
                0
            } else {
                n
            };
            (start_norm, bounds.natural_max)
        } else {
            (n, n)
        }
    };

    let mut mask = 0u64;
    let mut v = start;
    while v <= end {
        let bit = if bounds.fold_seven_to_zero && v == 7 {
            0
        } else {
            v
        };
        mask |= 1u64 << bit;
        v = v.saturating_add(step);
    }
    Ok(mask)
}

fn parse_strict_u32(raw: &str, full_expr: &str) -> Result<u32, SchedulerError> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(SchedulerError::InvalidCron {
            expr: full_expr.to_owned(),
            reason: format!("invalid unsigned integer '{raw}'"),
        });
    }
    raw.parse::<u32>().map_err(|_| SchedulerError::InvalidCron {
        expr: full_expr.to_owned(),
        reason: format!("integer overflow '{raw}'"),
    })
}

fn parse_num(raw: &str, min: u32, max: u32, full_expr: &str) -> Result<u32, SchedulerError> {
    let val = parse_strict_u32(raw, full_expr)?;
    if val < min || val > max {
        return Err(SchedulerError::InvalidCron {
            expr: full_expr.to_owned(),
            reason: format!("value {val} out of allowed range {min}..={max}"),
        });
    }
    Ok(val)
}

struct UtcDateTime {
    month: u32,
    day: u32,
    weekday: u32,
    hour: u32,
    minute: u32,
}

fn decompose_utc(unix_secs: u64) -> UtcDateTime {
    let days = i64::try_from(unix_secs / 86_400).unwrap_or(0);
    let secs_of_day = unix_secs % 86_400;
    let hour = u32::try_from(secs_of_day / 3_600).unwrap_or(0);
    let minute = u32::try_from((secs_of_day % 3_600) / 60).unwrap_or(0);
    // 1970-01-01 为周四 (4)，0=周日..6=周六
    let weekday = u32::try_from((days + 4).rem_euclid(7)).unwrap_or(0);

    // Howard Hinnant 的 civil_from_days 把 3 月作为年初，将闰日放在年末。
    // 把 Unix 纪元移到该历法的起点后，先取 400 年周期内的天数，再求年内偏移。
    // 3 月到次年 2 月按每 5 个月 153 天换算，最后映射回公历月。
    let z = days + 719_468;
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = u32::try_from(doy - (153 * mp + 2) / 5 + 1).unwrap_or(1);
    let month = u32::try_from(if mp < 10 { mp + 3 } else { mp - 9 }).unwrap_or(1);

    UtcDateTime {
        month,
        day,
        weekday,
        hour,
        minute,
    }
}
