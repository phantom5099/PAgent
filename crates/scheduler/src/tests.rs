use crate::CronExpr;

#[test]
fn cron_expr_parses_five_fields_and_matches_utc_timestamps() {
    // 2024-02-29 12:30:00 UTC 是周四 (dow=4)
    let thu_leap = 1_709_209_800u64;
    assert!(
        CronExpr::parse("30 12 29 2 4")
            .unwrap()
            .matches_utc(thu_leap)
    );
    assert!(
        CronExpr::parse("*/15 10-14 * 2 1-5")
            .unwrap()
            .matches_utc(thu_leap)
    );
    assert!(
        !CronExpr::parse("31 12 29 2 4")
            .unwrap()
            .matches_utc(thu_leap)
    );
    // 标准 Vixie DOM+DOW OR 语义：29 日与周日均非 `*` 时命中其一即匹配；仅限定 DOW=* 或 DOM=* 时精确匹配
    assert!(
        CronExpr::parse("30 12 29 2 0")
            .unwrap()
            .matches_utc(thu_leap)
    );
    assert!(
        !CronExpr::parse("30 12 15 2 0")
            .unwrap()
            .matches_utc(thu_leap)
    );
    assert!(
        !CronExpr::parse("30 12 * 2 0")
            .unwrap()
            .matches_utc(thu_leap)
    );

    // 周日支持 0 和 7；dow 的开放步长 1/2 展开为 1,3,5 绝不折返周日 (0)
    let sun_epoch_plus_3d = 3 * 86_400; // 1970-01-04 00:00 UTC (Sunday)
    assert!(
        CronExpr::parse("0 0 * * 7")
            .unwrap()
            .matches_utc(sun_epoch_plus_3d)
    );
    assert!(
        CronExpr::parse("0 0 * * 0")
            .unwrap()
            .matches_utc(sun_epoch_plus_3d)
    );
    assert!(
        !CronExpr::parse("0 0 * * 1/2")
            .unwrap()
            .matches_utc(sun_epoch_plus_3d)
    );
    assert!(
        CronExpr::parse("0 0 * * 5-7")
            .unwrap()
            .matches_utc(sun_epoch_plus_3d)
    );
    assert!(CronExpr::parse("*/0 * * * *").is_err());
    assert!(CronExpr::parse("+5 * * * *").is_err());
    assert!(CronExpr::parse("* * * *").is_err());
    assert!(CronExpr::parse("60 * * * *").is_err());
}
