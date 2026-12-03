use std::panic::catch_unwind;

use anyhow::Result;

macro_rules! run_case {
    (sync $test:path) => {
        $crate::tests::CaseResult::into_result($test())
    };
    (async $test:path) => {
        $crate::tests::CaseResult::into_result(
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?
                .block_on($test()),
        )
    };
}

macro_rules! unit_cases {
    ($($kind:ident $case:ident),+ $(,)?) => {
        cases!($($kind $case),+);

        #[cfg(test)]
        mod cargo_tests {
            $(
                #[test]
                fn $case() -> ::anyhow::Result<()> {
                    run_case!($kind super::$case)
                }
            )+
        }
    };
}

macro_rules! cases {
    ($($kind:ident $case:ident),+ $(,)?) => {
        pub(in crate::tests) const CASES: &[$crate::tests::Case] = &[
            $($crate::tests::Case { name: stringify!($case), run: || run_case!($kind $case) },)+
        ];
    };
}

pub(crate) mod api_e2e;
mod integration;
mod unit;

struct Case {
    name: &'static str,
    run: fn() -> Result<()>,
}

trait CaseResult {
    fn into_result(self) -> Result<()>;
}

impl CaseResult for () {
    fn into_result(self) -> Result<()> {
        Ok(())
    }
}

impl CaseResult for Result<()> {
    fn into_result(self) -> Result<()> {
        self
    }
}

pub(crate) fn run_module() -> i32 {
    run("Unit tests", unit::SUITES)
}

pub(crate) fn run_integration() -> i32 {
    run("Integration tests", integration::SUITES)
}

fn run(name: &str, suites: &[&[Case]]) -> i32 {
    let mut passed = 0;
    let mut failed = 0;
    println!("{name}");
    for case in suites.iter().flat_map(|suite| suite.iter()) {
        match catch_unwind(case.run) {
            Ok(Ok(())) => {
                println!("PASS {}", case.name);
                passed += 1;
            }
            Ok(Err(error)) => {
                eprintln!("FAIL {}: {error:#}", case.name);
                failed += 1;
            }
            Err(_) => {
                eprintln!("FAIL {}", case.name);
                failed += 1;
            }
        }
    }
    println!("{name}: {passed} passed, {failed} failed");
    i32::from(failed > 0)
}
