//! Calendar helpers shared by the pipelines.

use chrono::NaiveDate;

/// Today's date in UTC.
///
/// The feeds partition days by UTC midnight, so a local date would open or
/// close the wrong bucket near midnight.
#[must_use]
pub fn utc_today() -> NaiveDate {
    chrono::Utc::now().date_naive()
}

/// The day before `date`, or `date` itself at the calendar minimum.
#[must_use]
pub fn yesterday(date: NaiveDate) -> NaiveDate {
    date.pred_opt().unwrap_or(date)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn yesterday_steps_back_one_day() {
        let date = NaiveDate::from_ymd_opt(2024, 3, 1).unwrap();
        assert_eq!(
            yesterday(date),
            NaiveDate::from_ymd_opt(2024, 2, 29).unwrap()
        );
    }

    #[test]
    fn yesterday_at_the_minimum_stays_put() {
        assert_eq!(yesterday(NaiveDate::MIN), NaiveDate::MIN);
    }
}
