use crate::entities::billing::{Budget, Rate, valid_wei};
use num_bigint::BigUint;

fn billed_once_after_adding_both_resources() {
    let price = BigUint::from(2_400_000_000_000u64);
    let rate =
        |minutes: &[Option<u64>]| Rate::new(price.clone(), 1000, 100_000_000_000, minutes).unwrap();
    let k = Rate::PRECISION;
    assert_eq!(
        rate(&[Some(k), None]).cost(1800, 50_000_000),
        10_000_000_000u64.into()
    );
    assert_eq!(
        rate(&[Some(k), None, Some(3 * k)]).cost(1800, 50_000_000),
        20_000_000_000u64.into()
    );
    assert_eq!(rate(&[None; 60]).cost(u64::MAX, u64::MAX), BigUint::ZERO);
    let one = Rate::new(24u32.into(), 1, 10000, &[Some(k)]).unwrap();
    assert_eq!(one.cost(0, 550), 5u8.into());
    assert_eq!(one.cost(0, 551), 6u8.into());
    assert_eq!(one.cost(18, 50), 1u8.into());
    assert!(Rate::new(price.clone(), 0, 1, &[Some(k)]).is_none());
    assert!(Rate::new(price, 1, 1, &[Some(33 * k)]).is_none());
    assert!(valid_wei(&"9".repeat(78)));
    for v in ["", "-1", "1.5", "00", "1e18", " 1", &"9".repeat(79)] {
        assert!(!valid_wei(v));
    }
}

fn one_daily_budget_is_shared_by_both_balances() {
    let mut budget = Budget {
        bonus: 240u32.into(),
        main: 100u32.into(),
        limit: 300u32.into(),
        spent: 0u32.into(),
        bonus_only: true,
    };
    let debit = |a: u32, b: u32| (BigUint::from(a), BigUint::from(b));
    assert_eq!(budget.debit(480u32.into()), debit(240, 0));
    budget.bonus_only = false;
    assert_eq!(budget.debit(480u32.into()), debit(240, 60));
    budget.spent = 50u32.into();
    assert_eq!(budget.debit(480u32.into()), debit(240, 10));
    budget.limit = 1000u32.into();
    assert_eq!(budget.debit(480u32.into()), debit(240, 100));
    budget.limit = 0u32.into();
    assert_eq!(budget.debit(480u32.into()), debit(0, 0));
}

fn calibration_overrides_the_budget_only_for_its_probe() {
    use crate::entities::billing::Access;
    use uuid::Uuid;
    let access = Access::default();
    let user = Uuid::new_v4();
    let probe = Uuid::new_v4();
    assert!(access.allows(user));
    access
        .allowed
        .store(Some(std::sync::Arc::new([user].into_iter().collect())));
    assert!(!access.allows(probe));
    assert!(access.start_calibration(probe));
    assert!(!access.start_calibration(user));
    assert!(access.allows(probe));
    assert!(!access.allows(user));
    access.finish_calibration();
    assert!(access.allows(user));
    assert!(!access.allows(probe));
}

fn daily_charges_never_exceed_either_available_balance() {
    for available in 0u32..=4 {
        for main in 0u32..=4 {
            for limit in 0u32..=9 {
                for spent in 0u32..=10 {
                    for bonus_only in [false, true] {
                        let account = Budget {
                            bonus: available.into(),
                            main: main.into(),
                            limit: limit.into(),
                            spent: spent.into(),
                            bonus_only,
                        };
                        for cost in [0u32, 1, 3, 7, 10] {
                            let (bonus, paid) = account.debit(cost.into());
                            let charge = cost
                                .min(limit.saturating_sub(spent))
                                .min(available + if bonus_only { 0 } else { main });
                            assert_eq!(&bonus + &paid, BigUint::from(charge));
                            assert!(paid <= account.main && bonus <= account.bonus);
                            assert!(paid == BigUint::ZERO || !bonus_only && bonus == account.bonus);
                        }
                    }
                }
            }
        }
    }
}

async fn disabled_billing_rejects_changes_before_validating_or_writing() -> anyhow::Result<()> {
    use crate::entities::{
        identity::{Agent, UserAgent, UserRole},
        shared::error_code::ErrorCode,
    };
    use crate::use_cases::{
        billing::{Accounts, Balance, BillingAvailability, GiveBonus, History, SavePreferences},
        errors::ApplicationError,
        pagination::Page,
    };
    use anyhow::Result;
    use uuid::Uuid;

    struct Disabled;
    impl BillingAvailability for Disabled {
        async fn billing_enabled(&self) -> Result<bool> {
            Ok(false)
        }
    }
    impl Accounts for Disabled {
        async fn balance(&self, _: Uuid) -> Result<Balance> {
            unreachable!()
        }
        async fn preferences(&self, _: Uuid, _: bool, _: String) -> Result<(), ApplicationError> {
            unreachable!()
        }
        async fn grant(&self, _: Uuid, _: String) -> Result<bool, ApplicationError> {
            unreachable!()
        }
        async fn history(&self, _: Uuid, _: History, _: Page) -> Result<Vec<serde_json::Value>> {
            unreachable!()
        }
        async fn announce(&self, _: String) -> Result<()> {
            unreachable!()
        }
    }

    let user = Uuid::new_v4();
    let agent = Agent::User(UserAgent {
        uuid: user,
        role: UserRole::User,
    });
    let owner = Agent::User(UserAgent {
        uuid: Uuid::new_v4(),
        role: UserRole::Owner,
    });
    for amount in ["10", "-1"] {
        let limit = SavePreferences(Disabled)
            .execute(&agent, false, amount.into())
            .await;
        let grant = GiveBonus(Disabled)
            .execute(&owner, user, amount.into())
            .await;
        for error in [limit.map(drop).unwrap_err(), grant.unwrap_err()] {
            assert_eq!(
                error.error_code(),
                Some(ErrorCode::FeatureDisabled.number())
            );
        }
    }
    Ok(())
}

fn calibration_distinguishes_resource_pressure_from_delivery_and_storage() {
    use crate::entities::operations::calibration::{
        CalibrationReport, CalibrationStep, StopReason::*,
    };
    use crate::entities::{language::Language, operations::OperationKind};
    let mut report = CalibrationReport::default();
    let mut step = CalibrationStep {
        messages_per_second: 2560,
        cpu_percent: Some(70.0),
        ram_percent: Some(67.0),
        network_percent: Some(40.0),
        ..Default::default()
    };
    assert_eq!(step.resource_limit(report.resource_limit_percent), None);
    report.steps.push(step.clone());
    let mut legacy = serde_json::to_value(&report).unwrap();
    for key in [
        "route_count",
        "mqtt_window",
        "mqtt_queue_limit",
        "mqtt_rate_limit",
    ] {
        legacy.as_object_mut().unwrap().remove(key);
    }
    for key in [
        "mqtt_window",
        "mqtt_elapsed_ms",
        "mqtt_broker_sent_per_second",
        "mqtt_sent_messages",
        "mqtt_queue_full_drops",
        "mqtt_quota_drops",
        "routing_samples",
        "queue_p95_upper_micros",
        "publish_p95_upper_micros",
    ] {
        legacy["steps"][0].as_object_mut().unwrap().remove(key);
    }
    let legacy: CalibrationReport = serde_json::from_value(legacy).unwrap();
    assert_eq!(legacy.route_count, 1);
    assert_eq!(legacy.steps[0].routing_samples, None);
    assert_eq!(legacy.steps[0].mqtt_sent_messages, None);
    assert_eq!(legacy.steps[0].mqtt_queue_full_drops, None);
    assert_eq!(legacy.steps[0].mqtt_quota_drops, None);
    step.messages_per_second = 5120;
    step.ram_percent = Some(70.01);
    assert_eq!(
        step.resource_limit(report.resource_limit_percent),
        Some(Ram)
    );
    step.network_percent = Some(80.0);
    assert_eq!(
        step.resource_limit(report.resource_limit_percent),
        Some(Network)
    );
    step.cpu_percent = Some(91.5);
    assert_eq!(
        step.resource_limit(report.resource_limit_percent),
        Some(Cpu)
    );
    report.steps.push(step);
    for reason in [
        Cpu,
        Ram,
        Network,
        MqttDelivery,
        ProcessingTimeout,
        DatapipeTimeout,
    ] {
        report.steps[1].stop_reason = Some(reason);
        report.finish(reason);
        assert_eq!(report.ops_per_second, Some(5120));
        let summary = report.notification().unwrap();
        let translated = Language::Ru.operation_result(OperationKind::Calibration, &summary);
        assert!(translated.contains("Q = 5120 UnitIO/s"));
        assert!(!translated.contains("Ошибка"));
        assert_ne!(summary, translated);
    }
    for reason in [
        Measurement,
        Interrupted,
        Launch,
        Mqtt,
        MqttTimeout,
        Save,
        Datapipe,
    ] {
        report.finish(reason);
        assert!(report.ops_per_second.is_none());
        assert!(report.notification().is_err());
    }
    report.steps.remove(0);
    report.finish(DatapipeTimeout);
    assert_eq!(report.ops_per_second, None);
    report.steps[0].stop_reason = None;
    report.finish(MaxRate);
    assert_eq!(report.ops_per_second, Some(10240));
}

fn calibration_search_brackets_the_limit_and_keeps_the_best_rate() {
    use crate::entities::operations::calibration::{
        CalibrationLimits, CalibrationReport, CalibrationStep, StopReason,
    };
    let defaults = CalibrationLimits::new(128, 8192, "100/s", "30000/s").unwrap();
    assert_eq!(defaults.window, 80);
    assert_eq!(defaults.routes, 16);
    assert_eq!(defaults.queue, 128);
    let small = CalibrationLimits::new(8, 10, "240/m", "72000/h").unwrap();
    assert_eq!(small.window, 20);
    assert_eq!(small.routes, 4);
    assert_eq!(small.rate, 20);
    assert!(CalibrationLimits::new(128, 3, "20", "1500/s").is_none());
    assert!(CalibrationLimits::new(128, 4, "20", "0/s").is_none());
    for capacity in [
        0, 1, 2, 5, 28, 999, 1000, 5120, 9234, 10_322, 17_655, 22_013, 30_000, 45_000,
    ] {
        let mut report = CalibrationReport::default();
        let reason = loop {
            let rate = match report.next_attempt(defaults) {
                Ok((rate, _)) => rate,
                Err(limit) => break limit,
            };
            assert!(report.steps.len() < 20);
            assert!(rate > 0 && rate <= defaults.rate);
            assert!(
                report
                    .steps
                    .iter()
                    .all(|step| step.messages_per_second != rate)
            );
            report.steps.push(CalibrationStep {
                messages_per_second: rate,
                stop_reason: if rate > capacity + 1000 {
                    Some(StopReason::MqttDelivery)
                } else if rate > capacity {
                    Some(StopReason::Network)
                } else {
                    None
                },
                ..Default::default()
            });
        };
        report.finish(reason);
        if capacity == 0 {
            assert_eq!(report.ops_per_second, None);
            continue;
        }
        let best = report.ops_per_second.unwrap() as u64 / 2;
        let target = capacity.min(defaults.rate);
        assert!(best <= target && target - best <= best / 40);
        if target == defaults.rate {
            assert_eq!(reason, StopReason::MaxRate);
        } else {
            assert_eq!(reason, StopReason::Network);
        }
    }
}

fn calibration_retries_a_full_queue_and_can_resume_the_ramp() {
    use crate::entities::operations::calibration::{
        CalibrationLimits, CalibrationReport, CalibrationStep, StopReason,
    };
    let limits = CalibrationLimits::new(128, 8192, "100/s", "30000/s").unwrap();
    let mut report = CalibrationReport::default();
    let failed = CalibrationStep {
        messages_per_second: 1000,
        mqtt_window: Some(limits.window),
        mqtt_queue_full_drops: Some(3),
        stop_reason: Some(StopReason::MqttDelivery),
        ..Default::default()
    };
    report.steps.push(failed.clone());
    assert_eq!(report.next_attempt(limits), Ok((1000, 32)));
    report.steps.push(CalibrationStep {
        mqtt_window: Some(32),
        ..failed
    });
    assert_eq!(report.next_attempt(limits), Ok((250, 32)));
    report.steps[1].stop_reason = None;
    report.steps[1].mqtt_queue_full_drops = Some(0);
    assert_eq!(report.next_attempt(limits), Ok((2000, 32)));
    report.steps.push(CalibrationStep {
        messages_per_second: 2000,
        mqtt_window: Some(32),
        stop_reason: Some(StopReason::Cpu),
        ..Default::default()
    });
    assert_eq!(report.next_attempt(limits), Ok((1500, 32)));
    report.finish(StopReason::Cpu);
    assert_eq!(report.ops_per_second, Some(2000));
}

unit_cases!(
    sync calibration_retries_a_full_queue_and_can_resume_the_ramp,
    sync calibration_search_brackets_the_limit_and_keeps_the_best_rate,
    sync calibration_distinguishes_resource_pressure_from_delivery_and_storage,
    async disabled_billing_rejects_changes_before_validating_or_writing,
    sync billed_once_after_adding_both_resources,
    sync one_daily_budget_is_shared_by_both_balances,
    sync calibration_overrides_the_budget_only_for_its_probe,
    sync daily_charges_never_exceed_either_available_balance,
);
