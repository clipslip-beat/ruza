//! Durable recurring and one-shot schedules; ticks enqueue `TaskSpec` jobs atomically with deduplicated fire records.

use chrono::{DateTime, FixedOffset, TimeDelta, TimeZone, Timelike, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use sqlx::{Row, SqliteConnection};

use crate::{DefinitionKind, DefinitionRef, Error, Result, RunStatus, StopIntent, StopKind};

/// Grace window within which `MissedPolicy::Skip` still admits the most recent tick that just became due.
const MISSED_GRACE: TimeDelta = TimeDelta::seconds(1);

/// Maximum forward search horizon (5 years, accounting for leap years) when computing Cron occurrences.
const CRON_MAX_FORWARD_DAYS: i64 = 5 * 366;

/// Upper bound on `MissedPolicy::CatchUpBounded` per wakeup so a single transaction stays bounded.
const MAX_CATCH_UP_LIMIT: u32 = 1024;

/// Trigger policy governing when a durable schedule fires.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScheduleTrigger {
    Once {
        at: DateTime<Utc>,
    },
    Interval {
        every_ms: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        start_at: Option<DateTime<Utc>>,
    },
    Cron {
        expression: String,
        /// Fixed offset east of UTC; leave at 0 when `timezone` is set.
        #[serde(default)]
        offset_minutes: i32,
        /// IANA time zone such as `Europe/Berlin`, following daylight-saving transitions.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        timezone: Option<String>,
    },
}

/// Action taken when a schedule tick becomes due while the most recent run from this schedule is still active.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum OverlapPolicy {
    #[default]
    Skip,
    Allow,
    CancelPrevious,
}

/// Action taken when one or more scheduled ticks elapsed before the dispatcher observed them.
#[derive(Clone, Copy, Debug, Default, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[non_exhaustive]
pub enum MissedPolicy {
    #[default]
    Skip,
    CatchUpOne,
    CatchUpBounded {
        limit: u32,
    },
}

impl<'de> Deserialize<'de> for MissedPolicy {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
        enum Tagged {
            Skip,
            CatchUpOne,
            CatchUpBounded { limit: u32 },
        }

        let value = Value::deserialize(deserializer)?;
        if let Some(s) = value.as_str() {
            return match s {
                "skip" => Ok(Self::Skip),
                "catch_up_one" => Ok(Self::CatchUpOne),
                _ => Err(serde::de::Error::custom(format!(
                    "unknown missed_policy variant: {s}"
                ))),
            };
        }
        let tagged: Tagged = serde_json::from_value(value).map_err(serde::de::Error::custom)?;
        Ok(match tagged {
            Tagged::Skip => Self::Skip,
            Tagged::CatchUpOne => Self::CatchUpOne,
            Tagged::CatchUpBounded { limit } => Self::CatchUpBounded { limit },
        })
    }
}

/// Lifecycle state of a persisted schedule.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ScheduleStatus {
    Active,
    Paused,
}

impl ScheduleStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Paused => "paused",
        }
    }

    fn parse(raw: &str) -> Result<Self> {
        match raw {
            "active" => Ok(Self::Active),
            "paused" => Ok(Self::Paused),
            _ => Err(Error::Internal("invalid schedule status".into())),
        }
    }
}

/// Authoring specification for a durable schedule.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ScheduleSpec {
    pub id: String,
    pub target: DefinitionRef,
    pub input: Value,
    pub trigger: ScheduleTrigger,
    #[serde(default)]
    pub overlap_policy: OverlapPolicy,
    #[serde(default)]
    pub missed_policy: MissedPolicy,
}

impl ScheduleSpec {
    pub fn new(
        id: impl Into<String>,
        target: DefinitionRef,
        input: Value,
        trigger: ScheduleTrigger,
    ) -> Self {
        Self {
            id: id.into(),
            target,
            input,
            trigger,
            overlap_policy: OverlapPolicy::default(),
            missed_policy: MissedPolicy::default(),
        }
    }

    pub fn with_overlap_policy(mut self, policy: OverlapPolicy) -> Self {
        self.overlap_policy = policy;
        self
    }

    pub fn with_missed_policy(mut self, policy: MissedPolicy) -> Self {
        self.missed_policy = policy;
        self
    }

    pub(crate) fn validate(&self, reference_now: DateTime<Utc>) -> Result<()> {
        if self.id.trim().is_empty() || self.id.len() > 256 {
            return Err(Error::Invalid("schedule ID must be 1 to 256 bytes".into()));
        }
        if self.target.id.is_empty() || self.target.version.is_empty() {
            return Err(Error::Invalid(
                "schedule target and version cannot be empty".into(),
            ));
        }
        if !matches!(
            self.target.kind,
            DefinitionKind::Agent | DefinitionKind::Workflow
        ) {
            return Err(Error::Invalid(
                "schedule target must be an agent or workflow".into(),
            ));
        }
        if self.target.kind == DefinitionKind::Agent && !self.input.is_string() {
            return Err(Error::Invalid("agent input must be a string".into()));
        }
        if self.target.kind == DefinitionKind::Agent && self.target.version.starts_with("preview-")
        {
            return Err(Error::Invalid(
                "preview version must be run through preview entry".into(),
            ));
        }
        if let MissedPolicy::CatchUpBounded { limit } = self.missed_policy
            && (limit == 0 || limit > MAX_CATCH_UP_LIMIT)
        {
            return Err(Error::Invalid(format!(
                "catch_up_bounded limit must be between 1 and {MAX_CATCH_UP_LIMIT}"
            )));
        }
        match &self.trigger {
            ScheduleTrigger::Once { .. } => {}
            ScheduleTrigger::Interval { every_ms, .. } => {
                if *every_ms < 100 {
                    return Err(Error::Invalid(
                        "schedule interval must be at least 100ms".into(),
                    ));
                }
                let millis = i64::try_from(*every_ms)
                    .map_err(|_| Error::Invalid("schedule interval out of range".into()))?;
                if TimeDelta::try_milliseconds(millis).is_none() {
                    return Err(Error::Invalid("schedule interval out of range".into()));
                }
            }
            ScheduleTrigger::Cron {
                expression,
                offset_minutes,
                timezone,
            } => {
                let zone = CronZone::resolve(*offset_minutes, timezone.as_deref())?;
                let cron = CronSchedule::parse(expression)?;
                cron.next_from_or_after(reference_now, zone)?;
            }
        }
        Ok(())
    }
}

/// Persisted snapshot of a schedule and its computed next fire timestamp.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ScheduleRecord {
    pub id: String,
    pub revision: u64,
    pub status: ScheduleStatus,
    pub spec: ScheduleSpec,
    pub next_fire_at: Option<String>,
    pub last_fired_at: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

/// Audit record for an evaluated schedule fire slot.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScheduleFireRecord {
    pub schedule_id: String,
    pub scheduled_for: String,
    pub task_id: Option<String>,
    pub outcome: String,
    pub created_at: String,
}

/// Time zone a cron expression is evaluated in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CronZone {
    /// A fixed offset east of UTC, in minutes.
    Fixed(i32),
    /// An IANA time zone, following its daylight-saving transitions.
    Named(chrono_tz::Tz),
}

impl From<i32> for CronZone {
    fn from(offset_minutes: i32) -> Self {
        Self::Fixed(offset_minutes)
    }
}

impl From<chrono_tz::Tz> for CronZone {
    fn from(zone: chrono_tz::Tz) -> Self {
        Self::Named(zone)
    }
}

impl CronZone {
    /// Resolves a trigger's zone: an IANA `timezone` name, or else the fixed offset.
    pub fn resolve(offset_minutes: i32, timezone: Option<&str>) -> Result<Self> {
        match timezone {
            Some(_) if offset_minutes != 0 => Err(Error::Invalid(
                "set either a cron timezone or offset_minutes, not both".into(),
            )),
            Some(name) => name
                .parse::<chrono_tz::Tz>()
                .map(Self::Named)
                .map_err(|_| Error::Invalid("unknown cron timezone".into())),
            None => {
                validate_offset(offset_minutes)?;
                Ok(Self::Fixed(offset_minutes))
            }
        }
    }
}

/// Parsed cron schedule with minute granularity.
///
/// Five fields (`minute hour day_of_month month day_of_week`) or an alias such as `@daily`.
/// Besides lists, ranges and steps, fields accept `L` (last day), `#` (nth weekday) and `W`
/// (nearest weekday). Day of month and day of week combine with OR when both are restricted.
/// Evaluated in a [`CronZone`]; named zones follow daylight-saving transitions: a time skipped by
/// a spring-forward runs at the first instant after the gap, and a repeated time runs once.
#[derive(Clone, Debug)]
pub struct CronSchedule {
    expression: String,
    cron: croner::Cron,
}

impl PartialEq for CronSchedule {
    fn eq(&self, other: &Self) -> bool {
        self.expression == other.expression
    }
}

impl Eq for CronSchedule {}

impl CronSchedule {
    /// Parses a cron expression; it must occur at least once within any five-year window.
    pub fn parse(expression: &str) -> Result<Self> {
        if !expression.is_ascii() {
            return Err(Error::Invalid("cron expression must be ASCII".into()));
        }
        let trimmed = expression.trim();
        if !trimmed.starts_with('@') && trimmed.split_whitespace().count() != 5 {
            return Err(Error::Invalid(
                "cron expression must have exactly 5 fields (minute hour dom month dow)".into(),
            ));
        }
        if !trimmed.starts_with('@') {
            validate_cron_steps(trimmed)?;
        }
        let cron = croner::parser::CronParser::builder()
            .seconds(croner::parser::Seconds::Disallowed)
            .build()
            .parse(trimmed)
            .map_err(|error| Error::Invalid(format!("invalid cron expression: {error}")))?;
        let schedule = Self {
            expression: trimmed.to_owned(),
            cron,
        };
        // Every five-field pattern that can occur at all occurs within five years (leap days
        // included), so one search from a fixed point detects impossible day/month combinations.
        let reference = Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap();
        if schedule
            .next_from_or_after(reference, CronZone::Fixed(0))
            .is_err()
        {
            return Err(Error::Invalid(
                "cron day-of-month never occurs in any selected month".into(),
            ));
        }
        Ok(schedule)
    }

    /// The expression as given, without surrounding whitespace.
    pub fn expression(&self) -> &str {
        &self.expression
    }

    /// Computes the earliest matching tick strictly after `after` within a 5-year horizon.
    pub fn next_after(
        &self,
        after: DateTime<Utc>,
        zone: impl Into<CronZone>,
    ) -> Result<DateTime<Utc>> {
        let next_start = after
            .checked_add_signed(TimeDelta::nanoseconds(1))
            .ok_or_else(|| Error::Invalid("cron timestamp overflow".into()))?;
        self.next_from_or_after(next_start, zone)
    }

    /// Computes the earliest matching tick at or after `start` within a 5-year horizon.
    pub fn next_from_or_after(
        &self,
        start: DateTime<Utc>,
        zone: impl Into<CronZone>,
    ) -> Result<DateTime<Utc>> {
        let horizon = start
            .checked_add_signed(TimeDelta::days(CRON_MAX_FORWARD_DAYS))
            .ok_or_else(|| Error::Invalid("cron timestamp out of range".into()))?;
        // Ticks are whole minutes; a start inside a second counts from the next whole second.
        let start = if start.nanosecond() > 0 {
            start
                .with_nanosecond(0)
                .and_then(|at| at.checked_add_signed(TimeDelta::seconds(1)))
                .ok_or_else(|| Error::Invalid("cron timestamp out of range".into()))?
        } else {
            start
        };
        let found = match zone.into() {
            CronZone::Fixed(offset_minutes) => {
                let offset = fixed_offset(offset_minutes)?;
                self.cron
                    .find_next_occurrence(&start.with_timezone(&offset), true)
                    .map(|at| at.with_timezone(&Utc))
            }
            CronZone::Named(zone) => self
                .cron
                .find_next_occurrence(&start.with_timezone(&zone), true)
                .map(|at| at.with_timezone(&Utc)),
        };
        match found {
            Ok(at) if at <= horizon => Ok(at),
            _ => Err(Error::Invalid(
                "cron expression has no valid occurrence within 5 years".into(),
            )),
        }
    }

    /// Finds the latest matching tick at or before `end` and no earlier than `floor`.
    fn prev_at_or_before(
        &self,
        end: DateTime<Utc>,
        zone: impl Into<CronZone>,
        floor: DateTime<Utc>,
    ) -> Result<Option<DateTime<Utc>>> {
        if end < floor {
            return Ok(None);
        }
        let end = end
            .with_nanosecond(0)
            .ok_or_else(|| Error::Invalid("invalid cron end timestamp".into()))?;
        let found = match zone.into() {
            CronZone::Fixed(offset_minutes) => {
                let offset = fixed_offset(offset_minutes)?;
                self.cron
                    .find_previous_occurrence(&end.with_timezone(&offset), true)
                    .map(|at| at.with_timezone(&Utc))
            }
            CronZone::Named(zone) => self
                .cron
                .find_previous_occurrence(&end.with_timezone(&zone), true)
                .map(|at| at.with_timezone(&Utc)),
        };
        Ok(found.ok().filter(|at| *at >= floor))
    }
}

/// Rejects steps outside a field's span and reversed numeric ranges, which most cron dialects
/// would otherwise accept silently with surprising results.
fn validate_cron_steps(expression: &str) -> Result<()> {
    const SPANS: [(u32, u32); 5] = [(0, 59), (0, 23), (1, 31), (1, 12), (0, 7)];
    for (index, (field, (min, max))) in expression.split_whitespace().zip(SPANS).enumerate() {
        // Names belong to the month and weekday fields; `L` and `W` only to day fields.
        let letters_allowed = match index {
            0 | 1 => false,
            2 => field
                .chars()
                .all(|ch| !ch.is_ascii_alphabetic() || matches!(ch, 'L' | 'W')),
            _ => true,
        };
        if !letters_allowed && field.chars().any(|ch| ch.is_ascii_alphabetic()) {
            return Err(Error::Invalid(
                "cron field contains unexpected letters".into(),
            ));
        }
        for item in field.split(',') {
            if item.is_empty() {
                return Err(Error::Invalid("cron list has an empty item".into()));
            }
            let (range, step) = match item.split_once('/') {
                Some((range, step)) => (range, Some(step)),
                None => (item, None),
            };
            if let Some(step) = step {
                let step: u32 = step
                    .parse()
                    .map_err(|_| Error::Invalid("invalid cron step".into()))?;
                if step == 0 || step > max - min {
                    return Err(Error::Invalid(
                        "cron step is outside the field range".into(),
                    ));
                }
            }
            if let Some((low, high)) = range.split_once('-')
                && let (Ok(low), Ok(high)) = (low.parse::<u32>(), high.parse::<u32>())
                && low > high
            {
                return Err(Error::Invalid("cron range is reversed".into()));
            }
        }
    }
    Ok(())
}

fn validate_offset(offset_minutes: i32) -> Result<()> {
    if !(-840..=840).contains(&offset_minutes) {
        return Err(Error::Invalid(
            "cron UTC offset must be between -840 and 840 minutes".into(),
        ));
    }
    Ok(())
}

fn fixed_offset(offset_minutes: i32) -> Result<FixedOffset> {
    validate_offset(offset_minutes)?;
    FixedOffset::east_opt(offset_minutes * 60)
        .ok_or_else(|| Error::Invalid("invalid cron UTC offset".into()))
}

fn timestamp_parts(at: DateTime<Utc>) -> (i64, i64) {
    (at.timestamp(), i64::from(at.timestamp_subsec_nanos()))
}

fn timestamp_from_parts(s: i64, ns: i64) -> Result<DateTime<Utc>> {
    let nanos =
        u32::try_from(ns).map_err(|_| Error::Internal("invalid schedule nanoseconds".into()))?;
    DateTime::from_timestamp(s, nanos)
        .ok_or_else(|| Error::Internal("invalid schedule timestamp".into()))
}

fn compute_initial_next_fire(
    trigger: &ScheduleTrigger,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>> {
    match trigger {
        ScheduleTrigger::Once { at } => Ok(*at),
        ScheduleTrigger::Interval { every_ms, start_at } => {
            if let Some(start) = start_at {
                Ok(*start)
            } else {
                let delta = interval_delta(*every_ms)?;
                now.checked_add_signed(delta)
                    .ok_or_else(|| Error::Invalid("schedule interval overflow".into()))
            }
        }
        ScheduleTrigger::Cron {
            expression,
            offset_minutes,
            timezone,
        } => CronSchedule::parse(expression)?.next_from_or_after(
            now,
            CronZone::resolve(*offset_minutes, timezone.as_deref())?,
        ),
    }
}

fn compute_resumed_next_fire(
    trigger: &ScheduleTrigger,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>> {
    match trigger {
        ScheduleTrigger::Once { at } => Ok(*at),
        ScheduleTrigger::Interval { every_ms, start_at } => {
            let delta = interval_delta(*every_ms)?;
            if let Some(start) = start_at {
                if *start > now {
                    Ok(*start)
                } else {
                    next_interval_after(*start, *every_ms, now)
                }
            } else {
                now.checked_add_signed(delta)
                    .ok_or_else(|| Error::Invalid("schedule interval overflow".into()))
            }
        }
        ScheduleTrigger::Cron {
            expression,
            offset_minutes,
            timezone,
        } => CronSchedule::parse(expression)?.next_from_or_after(
            now,
            CronZone::resolve(*offset_minutes, timezone.as_deref())?,
        ),
    }
}

fn interval_delta(every_ms: u64) -> Result<TimeDelta> {
    let millis = i64::try_from(every_ms)
        .map_err(|_| Error::Invalid("schedule interval out of range".into()))?;
    TimeDelta::try_milliseconds(millis)
        .ok_or_else(|| Error::Invalid("schedule interval out of range".into()))
}

fn add_intervals(anchor: DateTime<Utc>, every_ms: u64, count: u128) -> Result<DateTime<Utc>> {
    let step_ms = u128::from(every_ms);
    let total_ms = step_ms
        .checked_mul(count)
        .and_then(|ms| i64::try_from(ms).ok())
        .ok_or_else(|| Error::Invalid("schedule interval overflow".into()))?;
    let delta = TimeDelta::try_milliseconds(total_ms)
        .ok_or_else(|| Error::Invalid("schedule interval overflow".into()))?;
    anchor
        .checked_add_signed(delta)
        .ok_or_else(|| Error::Invalid("schedule timestamp overflow".into()))
}

fn elapsed_nanos(from: DateTime<Utc>, to: DateTime<Utc>) -> i128 {
    let sec_diff = i128::from(to.timestamp()) - i128::from(from.timestamp());
    let ns_diff =
        i128::from(to.timestamp_subsec_nanos()) - i128::from(from.timestamp_subsec_nanos());
    sec_diff * 1_000_000_000 + ns_diff
}

fn next_interval_after(
    anchor: DateTime<Utc>,
    every_ms: u64,
    now: DateTime<Utc>,
) -> Result<DateTime<Utc>> {
    if anchor > now {
        return Ok(anchor);
    }
    let elapsed_ns = elapsed_nanos(anchor, now);
    let step_ns = i128::from(every_ms) * 1_000_000;
    let k_max = u128::try_from(elapsed_ns / step_ns).unwrap_or(0);
    add_intervals(anchor, every_ms, k_max + 1)
}

struct StoredSchedule {
    record: ScheduleRecord,
    next_fire: Option<DateTime<Utc>>,
}

fn from_row(row: &sqlx::sqlite::SqliteRow) -> Result<StoredSchedule> {
    let revision = u64::try_from(row.get::<i64, _>("revision"))
        .map_err(|_| Error::Internal("invalid schedule revision".into()))?;
    let status = ScheduleStatus::parse(row.get::<&str, _>("status"))?;
    let next_s: Option<i64> = row.get("next_fire_s");
    let next_ns: Option<i64> = row.get("next_fire_ns");
    let next_fire = match (next_s, next_ns) {
        (Some(s), Some(ns)) => Some(timestamp_from_parts(s, ns)?),
        (None, None) => None,
        _ => return Err(Error::Internal("incomplete schedule fire timestamp".into())),
    };
    let spec: ScheduleSpec = crate::runtime::decode(row.get("spec"))?;
    Ok(StoredSchedule {
        record: ScheduleRecord {
            id: row.get("id"),
            revision,
            status,
            spec,
            next_fire_at: next_fire.map(|dt| dt.to_rfc3339()),
            last_fired_at: row.get("last_fired_at"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        },
        next_fire,
    })
}

async fn get_stored(db: &mut SqliteConnection, id: &str) -> Result<Option<StoredSchedule>> {
    sqlx::query("SELECT * FROM schedules WHERE id=?")
        .bind(id)
        .fetch_optional(db)
        .await?
        .as_ref()
        .map(from_row)
        .transpose()
}

pub(crate) async fn due_schedules(
    db: &mut SqliteConnection,
    now: DateTime<Utc>,
    limit: u32,
) -> Result<Vec<String>> {
    let (now_s, now_ns) = timestamp_parts(now);
    Ok(sqlx::query_scalar(
        "SELECT id FROM schedules WHERE status='active' AND next_fire_s IS NOT NULL AND next_fire_ns IS NOT NULL AND (next_fire_s<? OR (next_fire_s=? AND next_fire_ns<=?)) ORDER BY next_fire_s,next_fire_ns,id LIMIT ?",
    )
    .bind(now_s)
    .bind(now_s)
    .bind(now_ns)
    .bind(i64::from(limit))
    .fetch_all(db)
    .await?)
}

pub(crate) async fn next_schedule_deadline(
    db: &mut SqliteConnection,
) -> Result<Option<(i64, i64)>> {
    Ok(sqlx::query_as(
        "SELECT next_fire_s,next_fire_ns FROM schedules WHERE status='active' AND next_fire_s IS NOT NULL AND next_fire_ns IS NOT NULL ORDER BY next_fire_s,next_fire_ns LIMIT 1",
    )
    .fetch_optional(db)
    .await?)
}

#[derive(Clone, Debug)]
enum ActivePrevious {
    UnboundTask(String),
    ActiveRun {
        task_id: String,
        run_id: crate::RunId,
    },
}

async fn latest_active_previous(
    db: &mut SqliteConnection,
    schedule_id: &str,
) -> Result<Option<ActivePrevious>> {
    let prev_task_id: Option<String> = sqlx::query_scalar(
        "SELECT task_id FROM schedule_fires WHERE schedule_id=? AND task_id IS NOT NULL ORDER BY scheduled_for_s DESC,scheduled_for_ns DESC LIMIT 1",
    )
    .bind(schedule_id)
    .fetch_optional(&mut *db)
    .await?;
    let Some(task_id) = prev_task_id else {
        return Ok(None);
    };
    let Some(task) = crate::harness::get(&mut *db, &task_id).await? else {
        return Ok(None);
    };
    if let Some(run_id) = task.run_id {
        let Some(raw_run) = sqlx::query_scalar::<_, String>("SELECT data FROM runs WHERE id=?")
            .bind(&run_id)
            .fetch_optional(&mut *db)
            .await?
        else {
            return Ok(None);
        };
        let run: crate::Run = crate::runtime::decode(&raw_run)?;
        if matches!(
            run.status,
            RunStatus::Waiting
                | RunStatus::Running
                | RunStatus::Suspended
                | RunStatus::OutcomeUnknown
        ) {
            return Ok(Some(ActivePrevious::ActiveRun { task_id, run_id }));
        }
        Ok(None)
    } else if task.enqueue_state == Some(crate::harness::EnqueueState::Queued) {
        Ok(Some(ActivePrevious::UnboundTask(task_id)))
    } else {
        Ok(None)
    }
}

struct TickPlan {
    ticks_to_fire: Vec<DateTime<Utc>>,
    skipped_missed: Option<DateTime<Utc>>,
    next_fire: Option<DateTime<Utc>>,
}

fn plan_due_ticks(
    spec: &ScheduleSpec,
    current_next_fire: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<TickPlan> {
    match &spec.trigger {
        ScheduleTrigger::Once { .. } => match spec.missed_policy {
            MissedPolicy::Skip => {
                if now.signed_duration_since(current_next_fire) <= MISSED_GRACE {
                    Ok(TickPlan {
                        ticks_to_fire: vec![current_next_fire],
                        skipped_missed: None,
                        next_fire: None,
                    })
                } else {
                    Ok(TickPlan {
                        ticks_to_fire: Vec::new(),
                        skipped_missed: Some(current_next_fire),
                        next_fire: None,
                    })
                }
            }
            MissedPolicy::CatchUpOne | MissedPolicy::CatchUpBounded { .. } => Ok(TickPlan {
                ticks_to_fire: vec![current_next_fire],
                skipped_missed: None,
                next_fire: None,
            }),
        },
        ScheduleTrigger::Interval { every_ms, .. } => {
            let elapsed_ns = elapsed_nanos(current_next_fire, now).max(0);
            let step_ns = i128::from(*every_ms) * 1_000_000;
            let k_max = u128::try_from(elapsed_ns / step_ns).unwrap_or(0);
            let latest_due = add_intervals(current_next_fire, *every_ms, k_max)?;
            let next_future = add_intervals(current_next_fire, *every_ms, k_max + 1)?;

            match spec.missed_policy {
                MissedPolicy::Skip => {
                    if now.signed_duration_since(latest_due) <= MISSED_GRACE {
                        Ok(TickPlan {
                            ticks_to_fire: vec![latest_due],
                            skipped_missed: None,
                            next_fire: Some(next_future),
                        })
                    } else {
                        Ok(TickPlan {
                            ticks_to_fire: Vec::new(),
                            skipped_missed: Some(latest_due),
                            next_fire: Some(next_future),
                        })
                    }
                }
                MissedPolicy::CatchUpOne => Ok(TickPlan {
                    ticks_to_fire: vec![latest_due],
                    skipped_missed: None,
                    next_fire: Some(next_future),
                }),
                MissedPolicy::CatchUpBounded { limit } => {
                    let total_due = k_max + 1;
                    let count = total_due.min(u128::from(limit));
                    let start_k = total_due - count;
                    let mut ticks = Vec::with_capacity(usize::try_from(count).unwrap_or(0));
                    for k in start_k..=k_max {
                        ticks.push(add_intervals(current_next_fire, *every_ms, k)?);
                    }
                    Ok(TickPlan {
                        ticks_to_fire: ticks,
                        skipped_missed: None,
                        next_fire: Some(next_future),
                    })
                }
            }
        }
        ScheduleTrigger::Cron {
            expression,
            offset_minutes,
            timezone,
        } => {
            let cron = CronSchedule::parse(expression)?;
            let zone = CronZone::resolve(*offset_minutes, timezone.as_deref())?;
            let next_future = cron.next_after(now, zone).ok();

            match spec.missed_policy {
                MissedPolicy::Skip => {
                    let grace_floor = std::cmp::max(current_next_fire, now - MISSED_GRACE);
                    match cron.next_from_or_after(grace_floor, zone) {
                        Ok(tick) if tick <= now => Ok(TickPlan {
                            ticks_to_fire: vec![tick],
                            skipped_missed: None,
                            next_fire: next_future,
                        }),
                        _ => Ok(TickPlan {
                            ticks_to_fire: Vec::new(),
                            skipped_missed: Some(current_next_fire),
                            next_fire: next_future,
                        }),
                    }
                }
                MissedPolicy::CatchUpOne => {
                    let latest = cron
                        .prev_at_or_before(now, zone, current_next_fire)?
                        .unwrap_or(current_next_fire);
                    Ok(TickPlan {
                        ticks_to_fire: vec![latest],
                        skipped_missed: None,
                        next_fire: next_future,
                    })
                }
                MissedPolicy::CatchUpBounded { limit } => {
                    let max_items = usize::try_from(limit).unwrap_or(MAX_CATCH_UP_LIMIT as usize);
                    let mut rev_ticks = Vec::with_capacity(max_items.min(64));
                    let mut cursor = now;
                    while rev_ticks.len() < max_items && cursor >= current_next_fire {
                        let Some(tick) = cron.prev_at_or_before(cursor, zone, current_next_fire)?
                        else {
                            break;
                        };
                        rev_ticks.push(tick);
                        let Some(prev_cursor) = tick.checked_sub_signed(TimeDelta::nanoseconds(1))
                        else {
                            break;
                        };
                        cursor = prev_cursor;
                    }
                    if rev_ticks.is_empty() {
                        rev_ticks.push(current_next_fire);
                    } else {
                        rev_ticks.reverse();
                    }
                    Ok(TickPlan {
                        ticks_to_fire: rev_ticks,
                        skipped_missed: None,
                        next_fire: next_future,
                    })
                }
            }
        }
    }
}

impl crate::Runtime {
    pub(crate) async fn validate_schedule_target_in_tx(
        &self,
        db: &mut SqliteConnection,
        target: &DefinitionRef,
        input: &Value,
    ) -> Result<()> {
        match target.kind {
            DefinitionKind::Workflow => {
                if !self.inner.registry.has_version(target) {
                    return Err(Error::NotFound("target version is not registered".into()));
                }
                self.inner.registry.validate_initial_workflow_input(
                    &target.id,
                    &target.version,
                    input,
                )?;
            }
            DefinitionKind::Agent => {
                if self.inner.registry.has_static_agent_id(&target.id) {
                    if !self.inner.registry.has_version(target) {
                        return Err(Error::NotFound("target version is not registered".into()));
                    }
                } else {
                    if crate::config::get_published(&mut *db, target)
                        .await?
                        .is_none()
                    {
                        return Err(Error::NotFound("target version is not registered".into()));
                    }
                    self.materialize_agent_config_in_tx(db, target).await?;
                }
            }
            DefinitionKind::Tool | DefinitionKind::Scorer => {
                return Err(Error::Invalid(
                    "schedule target must be an agent or workflow".into(),
                ));
            }
        }
        Ok(())
    }

    /// Creates a new active schedule after validating its target and computing the initial fire deadline.
    pub async fn create_schedule(&self, spec: ScheduleSpec) -> Result<ScheduleRecord> {
        let now = Utc::now();
        spec.validate(now)?;
        let mut tx = self.write_tx().await?;
        if self.inner.shutdown.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        self.validate_schedule_target_in_tx(tx.db(), &spec.target, &spec.input)
            .await?;
        if get_stored(tx.db(), &spec.id).await?.is_some() {
            return Err(Error::Conflict("schedule already exists".into()));
        }
        let next_fire = compute_initial_next_fire(&spec.trigger, now)?;
        let (next_s, next_ns) = timestamp_parts(next_fire);
        let time = crate::runtime::now();
        sqlx::query(
            "INSERT INTO schedules(id,revision,status,next_fire_s,next_fire_ns,last_fired_at,spec,created_at,updated_at) VALUES(?,1,'active',?,?,NULL,?,?,?)",
        )
        .bind(&spec.id)
        .bind(next_s)
        .bind(next_ns)
        .bind(crate::runtime::encode(&spec)?)
        .bind(&time)
        .bind(&time)
        .execute(tx.db())
        .await?;
        let stored = get_stored(tx.db(), &spec.id)
            .await?
            .ok_or_else(|| Error::Internal("schedule missing after insert".into()))?;
        self.inner
            .has_schedules
            .store(true, std::sync::atomic::Ordering::Release);
        tx.mark_scheduler_dirty();
        tx.commit().await?;
        Ok(stored.record)
    }

    /// Updates a schedule specification using compare-and-swap on `revision`.
    pub async fn update_schedule(
        &self,
        expected_revision: u64,
        spec: ScheduleSpec,
    ) -> Result<ScheduleRecord> {
        if expected_revision == 0 {
            return Err(Error::Invalid(
                "expected_revision must be at least 1".into(),
            ));
        }
        let now = Utc::now();
        spec.validate(now)?;
        let expected_i64 = i64::try_from(expected_revision)
            .map_err(|_| Error::Invalid("schedule revision overflow".into()))?;
        let next_revision = expected_revision
            .checked_add(1)
            .and_then(|v| i64::try_from(v).ok())
            .ok_or_else(|| Error::Invalid("schedule revision overflow".into()))?;

        let mut tx = self.write_tx().await?;
        if self.inner.shutdown.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        self.validate_schedule_target_in_tx(tx.db(), &spec.target, &spec.input)
            .await?;
        let existing = get_stored(tx.db(), &spec.id)
            .await?
            .ok_or_else(|| Error::NotFound("schedule does not exist".into()))?;
        if existing.record.revision != expected_revision {
            return Err(Error::Conflict("schedule revision conflict".into()));
        }

        let (next_s, next_ns) = if existing.record.status == ScheduleStatus::Active {
            let next_fire = compute_initial_next_fire(&spec.trigger, now)?;
            let (s, ns) = timestamp_parts(next_fire);
            (Some(s), Some(ns))
        } else {
            (None, None)
        };
        let time = crate::runtime::now();
        let changed = sqlx::query(
            "UPDATE schedules SET revision=?,next_fire_s=?,next_fire_ns=?,spec=?,updated_at=? WHERE id=? AND revision=?",
        )
        .bind(next_revision)
        .bind(next_s)
        .bind(next_ns)
        .bind(crate::runtime::encode(&spec)?)
        .bind(&time)
        .bind(&spec.id)
        .bind(expected_i64)
        .execute(tx.db())
        .await?
        .rows_affected();
        if changed != 1 {
            return Err(Error::Conflict("schedule revision conflict".into()));
        }
        let updated = get_stored(tx.db(), &spec.id)
            .await?
            .ok_or_else(|| Error::Internal("schedule missing after update".into()))?;
        self.inner
            .has_schedules
            .store(true, std::sync::atomic::Ordering::Release);
        tx.mark_scheduler_dirty();
        tx.commit().await?;
        Ok(updated.record)
    }

    /// Reads a persisted schedule by ID.
    pub async fn get_schedule(&self, id: &str) -> Result<ScheduleRecord> {
        let mut db = self.inner.pool.acquire().await?;
        get_stored(&mut db, id)
            .await?
            .map(|s| s.record)
            .ok_or_else(|| Error::NotFound("schedule does not exist".into()))
    }

    /// Lists all persisted schedules ordered by creation timestamp and ID.
    pub async fn list_schedules(&self) -> Result<Vec<ScheduleRecord>> {
        let rows = sqlx::query("SELECT * FROM schedules ORDER BY created_at,id")
            .fetch_all(&self.inner.pool)
            .await?;
        rows.iter().map(|row| Ok(from_row(row)?.record)).collect()
    }

    /// Lists fire ledger entries recorded for a schedule in chronological slot order.
    pub async fn list_schedule_fires(&self, id: &str) -> Result<Vec<ScheduleFireRecord>> {
        self.get_schedule(id).await?;
        let rows = sqlx::query(
            "SELECT schedule_id,scheduled_for_s,scheduled_for_ns,task_id,outcome,created_at FROM schedule_fires WHERE schedule_id=? ORDER BY scheduled_for_s,scheduled_for_ns",
        )
        .bind(id)
        .fetch_all(&self.inner.pool)
        .await?;
        rows.iter()
            .map(|row| {
                let dt = timestamp_from_parts(row.get(1), row.get(2))?;
                Ok(ScheduleFireRecord {
                    schedule_id: row.get(0),
                    scheduled_for: dt.to_rfc3339(),
                    task_id: row.get(3),
                    outcome: row.get(4),
                    created_at: row.get(5),
                })
            })
            .collect()
    }

    /// Pauses future triggers of a schedule without cancelling any already-running runs.
    pub async fn pause_schedule(&self, id: &str) -> Result<ScheduleRecord> {
        let mut tx = self.write_tx().await?;
        if self.inner.shutdown.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        let existing = get_stored(tx.db(), id)
            .await?
            .ok_or_else(|| Error::NotFound("schedule does not exist".into()))?;
        if existing.record.status == ScheduleStatus::Paused {
            return Ok(existing.record);
        }
        let time = crate::runtime::now();
        sqlx::query(
            "UPDATE schedules SET status='paused',next_fire_s=NULL,next_fire_ns=NULL,updated_at=? WHERE id=?",
        )
        .bind(&time)
        .bind(id)
        .execute(tx.db())
        .await?;
        let updated = get_stored(tx.db(), id)
            .await?
            .ok_or_else(|| Error::Internal("schedule missing after pause".into()))?;
        tx.commit().await?;
        Ok(updated.record)
    }

    /// Resumes a paused schedule, recomputing `next_fire` from `Utc::now()` and waking the dispatcher.
    pub async fn resume_schedule(&self, id: &str) -> Result<ScheduleRecord> {
        let now = Utc::now();
        let mut tx = self.write_tx().await?;
        if self.inner.shutdown.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        let existing = get_stored(tx.db(), id)
            .await?
            .ok_or_else(|| Error::NotFound("schedule does not exist".into()))?;
        if existing.record.status == ScheduleStatus::Active {
            return Ok(existing.record);
        }
        self.validate_schedule_target_in_tx(
            tx.db(),
            &existing.record.spec.target,
            &existing.record.spec.input,
        )
        .await?;
        if matches!(existing.record.spec.trigger, ScheduleTrigger::Once { .. }) {
            let fires: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM schedule_fires WHERE schedule_id=?")
                    .bind(id)
                    .fetch_one(tx.db())
                    .await?;
            if fires > 0 {
                return Err(Error::Conflict(
                    "one-shot schedule has already fired".into(),
                ));
            }
        }
        let next_fire = compute_resumed_next_fire(&existing.record.spec.trigger, now)?;
        let (next_s, next_ns) = timestamp_parts(next_fire);
        let time = crate::runtime::now();
        sqlx::query(
            "UPDATE schedules SET status='active',next_fire_s=?,next_fire_ns=?,updated_at=? WHERE id=?",
        )
        .bind(next_s)
        .bind(next_ns)
        .bind(&time)
        .bind(id)
        .execute(tx.db())
        .await?;
        let updated = get_stored(tx.db(), id)
            .await?
            .ok_or_else(|| Error::Internal("schedule missing after resume".into()))?;
        self.inner
            .has_schedules
            .store(true, std::sync::atomic::Ordering::Release);
        tx.mark_scheduler_dirty();
        tx.commit().await?;
        self.wake_scheduler();
        Ok(updated.record)
    }

    /// Deletes a schedule and its `schedule_fires` ledger entries in a single write transaction.
    pub async fn delete_schedule(&self, id: &str) -> Result<()> {
        let mut tx = self.write_tx().await?;
        if self.inner.shutdown.is_cancelled() {
            return Err(Error::ShuttingDown);
        }
        if get_stored(tx.db(), id).await?.is_none() {
            return Err(Error::NotFound("schedule does not exist".into()));
        }
        sqlx::query("DELETE FROM schedule_fires WHERE schedule_id=?")
            .bind(id)
            .execute(tx.db())
            .await?;
        sqlx::query("DELETE FROM schedules WHERE id=?")
            .bind(id)
            .execute(tx.db())
            .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Evaluates a due schedule atomically: records `schedule_fires`, enqueues `tasks`, and advances `next_fire`.
    pub(crate) async fn process_due_schedule(
        &self,
        schedule_id: &str,
        now: DateTime<Utc>,
    ) -> Result<()> {
        if self.inner.shutdown.is_cancelled() {
            return Ok(());
        }

        // Pre-cancel active previous run outside our batch tx when `CancelPrevious` is configured.
        {
            let mut db = self.inner.pool.acquire().await?;
            let pre_cancel = if let Some(stored) = get_stored(&mut db, schedule_id).await?
                && stored.record.status == ScheduleStatus::Active
                && stored.next_fire.is_some_and(|due| due <= now)
                && stored.record.spec.overlap_policy == OverlapPolicy::CancelPrevious
            {
                latest_active_previous(&mut db, schedule_id).await?
            } else {
                None
            };
            drop(db);
            if let Some(prev) = pre_cancel {
                let task_id = match prev {
                    ActivePrevious::UnboundTask(task_id)
                    | ActivePrevious::ActiveRun { task_id, .. } => task_id,
                };
                let _ = self.cancel_task(&task_id).await;
            }
        }

        let mut runs_to_cancel_after_commit = Vec::new();
        let mut tx = self.write_tx().await?;
        if self.inner.shutdown.is_cancelled() {
            return Ok(());
        }
        let Some(stored) = get_stored(tx.db(), schedule_id).await? else {
            return Ok(());
        };
        if stored.record.status != ScheduleStatus::Active {
            return Ok(());
        }
        let Some(current_next_fire) = stored.next_fire else {
            return Ok(());
        };
        if current_next_fire > now {
            return Ok(());
        }

        let spec = &stored.record.spec;
        let plan = plan_due_ticks(spec, current_next_fire, now)?;
        let mut last_fired_at: Option<String> = None;

        if let Some(missed_tick) = plan.skipped_missed {
            let (s, ns) = timestamp_parts(missed_tick);
            sqlx::query(
                "INSERT OR IGNORE INTO schedule_fires(schedule_id,scheduled_for_s,scheduled_for_ns,task_id,outcome,created_at) VALUES(?,?,?,NULL,'skipped_missed',?)",
            )
            .bind(schedule_id)
            .bind(s)
            .bind(ns)
            .bind(crate::runtime::now())
            .execute(tx.db())
            .await?;
        }

        for tick in &plan.ticks_to_fire {
            let (s, ns) = timestamp_parts(*tick);
            let already_recorded: Option<String> = sqlx::query_scalar(
                "SELECT outcome FROM schedule_fires WHERE schedule_id=? AND scheduled_for_s=? AND scheduled_for_ns=?",
            )
            .bind(schedule_id)
            .bind(s)
            .bind(ns)
            .fetch_optional(tx.db())
            .await?;
            if already_recorded.is_some() {
                continue;
            }

            match spec.overlap_policy {
                OverlapPolicy::Allow => {}
                OverlapPolicy::Skip => {
                    if latest_active_previous(tx.db(), schedule_id)
                        .await?
                        .is_some()
                    {
                        sqlx::query(
                            "INSERT OR IGNORE INTO schedule_fires(schedule_id,scheduled_for_s,scheduled_for_ns,task_id,outcome,created_at) VALUES(?,?,?,NULL,'skipped_overlap',?)",
                        )
                        .bind(schedule_id)
                        .bind(s)
                        .bind(ns)
                        .bind(crate::runtime::now())
                        .execute(tx.db())
                        .await?;
                        continue;
                    }
                }
                OverlapPolicy::CancelPrevious => {
                    if let Some(active) = latest_active_previous(tx.db(), schedule_id).await? {
                        match active {
                            ActivePrevious::UnboundTask(prev_task_id) => {
                                crate::harness::cancel_unbound_in_tx(tx.db(), &prev_task_id)
                                    .await?;
                            }
                            ActivePrevious::ActiveRun { run_id, .. } => {
                                if tx.get_stop(&run_id).await?.is_none() {
                                    tx.request_stop(
                                        &run_id,
                                        &StopIntent {
                                            kind: StopKind::Canceled,
                                            error: None,
                                            requested_at: crate::runtime::now(),
                                        },
                                    )
                                    .await?;
                                    runs_to_cancel_after_commit.push(run_id);
                                }
                            }
                        }
                    }
                }
            }

            let request_id = format!("sched:{schedule_id}:{s}:{ns}");
            let task_spec = crate::harness::TaskSpec::new(
                request_id,
                spec.target.clone(),
                spec.input.clone(),
                *tick,
            );
            let task = crate::harness::enqueue_in_tx(tx.db(), &task_spec).await?;
            self.inner
                .has_tasks
                .store(true, std::sync::atomic::Ordering::Release);
            let fired_at = crate::runtime::now();
            sqlx::query(
                "INSERT OR IGNORE INTO schedule_fires(schedule_id,scheduled_for_s,scheduled_for_ns,task_id,outcome,created_at) VALUES(?,?,?,?,'fired',?)",
            )
            .bind(schedule_id)
            .bind(s)
            .bind(ns)
            .bind(&task.id)
            .bind(&fired_at)
            .execute(tx.db())
            .await?;
            last_fired_at = Some(fired_at);
        }

        let (new_status, next_s, next_ns) = match plan.next_fire {
            Some(next) if !matches!(spec.trigger, ScheduleTrigger::Once { .. }) => {
                let (s, ns) = timestamp_parts(next);
                (ScheduleStatus::Active.as_str(), Some(s), Some(ns))
            }
            _ => (ScheduleStatus::Paused.as_str(), None, None),
        };
        let updated_at = crate::runtime::now();
        sqlx::query(
            "UPDATE schedules SET status=?,next_fire_s=?,next_fire_ns=?,last_fired_at=COALESCE(?,last_fired_at),updated_at=? WHERE id=?",
        )
        .bind(new_status)
        .bind(next_s)
        .bind(next_ns)
        .bind(&last_fired_at)
        .bind(&updated_at)
        .bind(schedule_id)
        .execute(tx.db())
        .await?;

        tx.commit().await?;
        for run_id in runs_to_cancel_after_commit {
            let _ = self.cancel(&run_id).await;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;

    fn utc(y: i32, m: u32, d: u32, h: u32, min: u32, s: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(y, m, d, h, min, s).single().unwrap()
    }

    #[test]
    fn cron_wildcards_steps_lists_and_ranges() {
        let every_15 = CronSchedule::parse("*/15 0-23/6 1,15 1-12/3 *").unwrap();
        let t0 = utc(2026, 1, 1, 0, 0, 0);
        assert_eq!(every_15.next_from_or_after(t0, 0).unwrap(), t0);
        assert_eq!(
            every_15.next_after(t0, 0).unwrap(),
            utc(2026, 1, 1, 0, 15, 0)
        );
        assert_eq!(
            every_15.next_after(utc(2026, 1, 1, 0, 45, 0), 0).unwrap(),
            utc(2026, 1, 1, 6, 0, 0)
        );
        assert_eq!(
            every_15.next_after(utc(2026, 1, 1, 18, 45, 0), 0).unwrap(),
            utc(2026, 1, 15, 0, 0, 0)
        );
        assert_eq!(
            every_15.next_after(utc(2026, 1, 15, 18, 45, 0), 0).unwrap(),
            utc(2026, 4, 1, 0, 0, 0)
        );

        let range_step = CronSchedule::parse("5-20/5 9-17/4 * * *").unwrap();
        assert_eq!(
            range_step.next_after(utc(2026, 5, 10, 9, 5, 0), 0).unwrap(),
            utc(2026, 5, 10, 9, 10, 0)
        );
        assert_eq!(
            range_step
                .next_after(utc(2026, 5, 10, 9, 20, 0), 0)
                .unwrap(),
            utc(2026, 5, 10, 13, 5, 0)
        );
        assert_eq!(
            range_step
                .next_after(utc(2026, 5, 10, 17, 20, 0), 0)
                .unwrap(),
            utc(2026, 5, 11, 9, 5, 0)
        );
    }

    #[test]
    fn cron_leap_years_and_month_boundaries() {
        let leap_day = CronSchedule::parse("30 8 29 2 *").unwrap();
        // 2024 is a leap year.
        assert_eq!(
            leap_day
                .next_after(utc(2024, 2, 28, 23, 59, 59), 0)
                .unwrap(),
            utc(2024, 2, 29, 8, 30, 0)
        );
        // After 2024-02-29, next Feb 29 is 2028-02-29 (within 5 years).
        assert_eq!(
            leap_day.next_after(utc(2024, 2, 29, 8, 30, 0), 0).unwrap(),
            utc(2028, 2, 29, 8, 30, 0)
        );
        // 2100 is not a leap year, so from 2097-03-01 the next Feb 29 is 2104 (> 5 years away).
        assert!(leap_day.next_after(utc(2097, 3, 1, 0, 0, 0), 0).is_err());

        // Day 31 skips 30-day months and February, rolling across year boundaries.
        let day_31 = CronSchedule::parse("0 12 31 * *").unwrap();
        assert_eq!(
            day_31.next_after(utc(2026, 1, 31, 12, 0, 0), 0).unwrap(),
            utc(2026, 3, 31, 12, 0, 0)
        );
        assert_eq!(
            day_31.next_after(utc(2026, 3, 31, 12, 0, 0), 0).unwrap(),
            utc(2026, 5, 31, 12, 0, 0)
        );
        assert_eq!(
            day_31.next_after(utc(2026, 12, 31, 12, 0, 0), 0).unwrap(),
            utc(2027, 1, 31, 12, 0, 0)
        );
    }

    #[test]
    fn cron_named_zones_follow_daylight_saving_transitions() {
        let daily = CronSchedule::parse("30 2 * * *").unwrap();
        let berlin = CronZone::resolve(0, Some("Europe/Berlin")).unwrap();
        // 2026-03-29: clocks jump from 02:00 CET to 03:00 CEST, so 02:30 does not exist and the
        // run happens at the first instant after the gap.
        let spring = daily
            .next_after(utc(2026, 3, 28, 12, 0, 0), berlin)
            .unwrap();
        assert_eq!(spring, utc(2026, 3, 29, 1, 0, 0));
        assert_eq!(
            daily.next_after(spring, berlin).unwrap(),
            utc(2026, 3, 30, 0, 30, 0)
        );
        // 2026-10-25: 02:30 happens twice, but the job runs once that day.
        let fall = daily
            .next_after(utc(2026, 10, 24, 12, 0, 0), berlin)
            .unwrap();
        let after = daily.next_after(fall, berlin).unwrap();
        assert!(after - fall >= TimeDelta::hours(24), "{fall} -> {after}");
        assert_eq!(
            after.date_naive(),
            NaiveDate::from_ymd_opt(2026, 10, 26).unwrap()
        );
        // Winter time is one hour east of UTC.
        assert_eq!(after, utc(2026, 10, 26, 1, 30, 0));
    }

    #[test]
    fn cron_zone_resolution_and_extended_syntax() {
        assert!(CronZone::resolve(60, Some("UTC")).is_err());
        assert!(CronZone::resolve(0, Some("Mars/Olympus")).is_err());
        assert!(CronZone::resolve(900, None).is_err());
        assert_eq!(
            CronZone::resolve(-300, None).unwrap(),
            CronZone::Fixed(-300)
        );
        let start = utc(2026, 1, 5, 10, 0, 0);
        assert_eq!(
            CronSchedule::parse("@daily")
                .unwrap()
                .next_after(start, 0)
                .unwrap(),
            utc(2026, 1, 6, 0, 0, 0)
        );
        // Last day of the month and the second Monday of the month.
        assert_eq!(
            CronSchedule::parse("0 9 L * *")
                .unwrap()
                .next_after(start, 0)
                .unwrap(),
            utc(2026, 1, 31, 9, 0, 0)
        );
        assert_eq!(
            CronSchedule::parse("0 9 * * 1#2")
                .unwrap()
                .next_after(start, 0)
                .unwrap(),
            utc(2026, 1, 12, 9, 0, 0)
        );
        assert!(CronSchedule::parse("0 9 * *").is_err());
        assert!(CronSchedule::parse("0 0 31 2 *").is_err());
    }

    #[test]
    fn cron_dom_and_dow_or_semantics_and_sunday_aliases() {
        // 2026-11-01 is a Sunday (dow = 0 or 7).
        let sun_zero = CronSchedule::parse("0 9 * * 0").unwrap();
        let sun_seven = CronSchedule::parse("0 9 * * 7").unwrap();
        let fri_to_sun = CronSchedule::parse("0 9 * * 5-7").unwrap();
        let start = utc(2026, 10, 31, 12, 0, 0); // Saturday
        assert_eq!(
            sun_zero.next_after(start, 0).unwrap(),
            utc(2026, 11, 1, 9, 0, 0)
        );
        assert_eq!(
            sun_seven.next_after(start, 0).unwrap(),
            utc(2026, 11, 1, 9, 0, 0)
        );
        assert_eq!(
            fri_to_sun
                .next_after(utc(2026, 10, 29, 12, 0, 0), 0)
                .unwrap(),
            utc(2026, 10, 30, 9, 0, 0) // Friday
        );

        // Neither DOM nor DOW is `*`: OR-semantics (15th of month OR Mondays).
        // 2026-11-01 is Sunday -> 2026-11-02 is Monday (matches DOW=1), 2026-11-15 is Sunday (matches DOM=15).
        let dom_or_dow = CronSchedule::parse("0 0 15 * 1").unwrap();
        assert_eq!(
            dom_or_dow.next_after(utc(2026, 11, 1, 0, 0, 0), 0).unwrap(),
            utc(2026, 11, 2, 0, 0, 0)
        );
        assert_eq!(
            dom_or_dow
                .next_after(utc(2026, 11, 14, 0, 0, 0), 0)
                .unwrap(),
            utc(2026, 11, 15, 0, 0, 0)
        );
        assert_eq!(
            dom_or_dow
                .next_after(utc(2026, 11, 15, 0, 0, 0), 0)
                .unwrap(),
            utc(2026, 11, 16, 0, 0, 0)
        );

        // Even when DOM=31 never happens in April, `0 0 31 4 1` matches Mondays in April via OR-semantics.
        let april_monday_or_31 = CronSchedule::parse("0 0 31 4 1").unwrap();
        assert_eq!(
            april_monday_or_31
                .next_after(utc(2026, 4, 1, 0, 0, 0), 0)
                .unwrap(),
            utc(2026, 4, 6, 0, 0, 0)
        );
    }

    #[test]
    fn cron_fixed_utc_offsets_and_backward_lookup() {
        // 00:30 local in UTC+8 (480 min) on Jan 1, 2027 is 2026-12-31T16:30:00Z.
        let ny_plus8 = CronSchedule::parse("30 0 1 1 *").unwrap();
        assert_eq!(
            ny_plus8
                .next_after(utc(2026, 12, 31, 16, 0, 0), 480)
                .unwrap(),
            utc(2026, 12, 31, 16, 30, 0)
        );

        // Backward search finds exact latest missed occurrences across month boundaries.
        let hourly = CronSchedule::parse("0 */6 * * *").unwrap();
        assert_eq!(
            hourly
                .prev_at_or_before(utc(2026, 3, 1, 5, 59, 59), 0, utc(2026, 2, 1, 0, 0, 0))
                .unwrap(),
            Some(utc(2026, 3, 1, 0, 0, 0))
        );
        assert_eq!(
            hourly
                .prev_at_or_before(
                    utc(2026, 3, 1, 0, 0, 0) - TimeDelta::seconds(1),
                    0,
                    utc(2026, 2, 1, 0, 0, 0)
                )
                .unwrap(),
            Some(utc(2026, 2, 28, 18, 0, 0))
        );
    }

    #[test]
    fn cron_and_schedule_reject_invalid_expressions_and_offsets() {
        for bad in [
            "",
            "* * * *",
            "* * * * * *",
            "60 * * * *",
            "* 24 * * *",
            "* * 0 * *",
            "* * 32 * *",
            "* * * 0 *",
            "* * * 13 *",
            "* * * * 8",
            "*/0 * * * *",
            "*/60 * * * *",
            "10-5 * * * *",
            "1-2-3 * * * *",
            "1,,2 * * * *",
            ",1 * * * *",
            "1, * * * *",
            "*/ * * * *",
            "1/2/3 * * * *",
            "+5 * * * *",
            "jan * * * *",
            "0 0 31 2 *",
            "0 0 30 2 *",
            "0 0 31 4 *",
            "0 0 31 2,4,6,9,11 *",
        ] {
            assert!(
                CronSchedule::parse(bad).is_err(),
                "expected invalid cron expression to fail: {bad}"
            );
        }

        let target = DefinitionRef {
            kind: DefinitionKind::Workflow,
            id: "flow".into(),
            version: "1".into(),
        };
        let now = utc(2026, 11, 18, 0, 0, 0);
        assert!(
            ScheduleSpec::new(
                "bad-interval",
                target.clone(),
                Value::Null,
                ScheduleTrigger::Interval {
                    every_ms: 99,
                    start_at: None,
                },
            )
            .validate(now)
            .is_err()
        );
        for bad_offset in [-841, 841, -1440, 1440] {
            assert!(
                ScheduleSpec::new(
                    "bad-offset",
                    target.clone(),
                    Value::Null,
                    ScheduleTrigger::Cron {
                        expression: "* * * * *".into(),
                        offset_minutes: bad_offset,
                        timezone: None,
                    },
                )
                .validate(now)
                .is_err()
            );
        }
        for valid_offset in [-840, 0, 330, 345, 840] {
            assert!(
                ScheduleSpec::new(
                    "ok-offset",
                    target.clone(),
                    Value::Null,
                    ScheduleTrigger::Cron {
                        expression: "0 12 * * *".into(),
                        offset_minutes: valid_offset,
                        timezone: None,
                    },
                )
                .validate(now)
                .is_ok()
            );
        }
    }

    #[test]
    fn missed_policy_planning_and_wire_serialization() {
        for policy in [
            MissedPolicy::Skip,
            MissedPolicy::CatchUpOne,
            MissedPolicy::CatchUpBounded { limit: 3 },
        ] {
            let encoded = serde_json::to_value(policy).unwrap();
            let decoded: MissedPolicy = serde_json::from_value(encoded).unwrap();
            assert_eq!(decoded, policy);
        }
        assert_eq!(
            serde_json::from_value::<MissedPolicy>(serde_json::json!("skip")).unwrap(),
            MissedPolicy::Skip
        );
        assert_eq!(
            serde_json::from_value::<MissedPolicy>(serde_json::json!("catch_up_one")).unwrap(),
            MissedPolicy::CatchUpOne
        );

        let target = DefinitionRef {
            kind: DefinitionKind::Workflow,
            id: "flow".into(),
            version: "1".into(),
        };
        let t0 = utc(2026, 11, 18, 12, 0, 0);
        let base_spec = ScheduleSpec::new(
            "interval",
            target,
            Value::Null,
            ScheduleTrigger::Interval {
                every_ms: 5_000,
                start_at: Some(t0),
            },
        );

        // 5 ticks due at 12:00:00, :05, :10, :15, :20; check at 12:00:22 (2s after :20 > 1s grace).
        let now_past_grace = utc(2026, 11, 18, 12, 0, 22);
        let skip_plan = plan_due_ticks(&base_spec, t0, now_past_grace).unwrap();
        assert!(skip_plan.ticks_to_fire.is_empty());
        assert_eq!(skip_plan.skipped_missed, Some(utc(2026, 11, 18, 12, 0, 20)));
        assert_eq!(skip_plan.next_fire, Some(utc(2026, 11, 18, 12, 0, 25)));

        let one_plan = plan_due_ticks(
            &base_spec
                .clone()
                .with_missed_policy(MissedPolicy::CatchUpOne),
            t0,
            now_past_grace,
        )
        .unwrap();
        assert_eq!(one_plan.ticks_to_fire, vec![utc(2026, 11, 18, 12, 0, 20)]);
        assert_eq!(one_plan.next_fire, Some(utc(2026, 11, 18, 12, 0, 25)));

        let bounded_plan = plan_due_ticks(
            &base_spec.with_missed_policy(MissedPolicy::CatchUpBounded { limit: 3 }),
            t0,
            now_past_grace,
        )
        .unwrap();
        assert_eq!(
            bounded_plan.ticks_to_fire,
            vec![
                utc(2026, 11, 18, 12, 0, 10),
                utc(2026, 11, 18, 12, 0, 15),
                utc(2026, 11, 18, 12, 0, 20),
            ]
        );
        assert_eq!(bounded_plan.next_fire, Some(utc(2026, 11, 18, 12, 0, 25)));
    }
}
