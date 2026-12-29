use pybeamguard_core::{
    analyze_flink_pipeline, analyze_pipeline_with_rules, analyze_spark_pipeline_with_rules,
    reporting::JsonReporter, reporting::Reporter, reporting::TextReporter, AnalysisResult,
    DataProfile, RiskSeverity, RulesConfig,
};
use std::fs;
use std::io::Read;

const VERSION: &str = env!("CARGO_PKG_VERSION");

// The CI exit-code contract shared by the family's gate tools (see "CI Exit
// Codes & Failure Modes" in the README). 0 and 1 are verdicts; 2 means there is
// none: bad usage, an unreadable input or a crash.
const EXIT_VIOLATION: i32 = 1;
const EXIT_ERROR: i32 = 2;

fn main() {
    // A panic would exit 101. `println!` panics when stdout is closed, so this
    // covers a closed pipe too.
    if std::panic::catch_unwind(run).is_err() {
        std::process::exit(EXIT_ERROR);
    }
}

fn run() {
    let args: Vec<String> = std::env::args().collect();

    if args.len() < 2 {
        // Nothing was checked, e.g. an empty variable in a CI script.
        print_help();
        std::process::exit(EXIT_ERROR);
    }

    let command = &args[1];

    match command.as_str() {
        "analyze" => {
            let arg_strs: Vec<&str> = args[2..].iter().map(|s| s.as_str()).collect();
            cmd_analyze(&arg_strs);
        }
        "help" | "--help" | "-h" => print_help(),
        "version" | "--version" | "-v" => println!("pybeamguard {VERSION}"),
        _ => {
            eprintln!("Unknown command: {}", command);
            print_help();
            std::process::exit(EXIT_ERROR);
        }
    }
}

/// Parse a `--fail-on` severity argument. Returns `None` for unrecognized values.
fn parse_severity(s: &str) -> Option<RiskSeverity> {
    match s.to_lowercase().as_str() {
        "info" => Some(RiskSeverity::Info),
        "low" => Some(RiskSeverity::Low),
        "medium" => Some(RiskSeverity::Medium),
        "high" => Some(RiskSeverity::High),
        "critical" => Some(RiskSeverity::Critical),
        _ => None,
    }
}

fn cmd_analyze(args: &[&str]) {
    if args.is_empty() {
        eprintln!(
            "Usage: pybeamguard analyze <pipeline.py> [--framework beam|flink|spark] [--data-profile <profile.json>] [--rules <rules.yaml>] [--format json|text] [--fail-on <severity>]"
        );
        std::process::exit(EXIT_ERROR);
    }

    let pipeline_file = args[0];
    let mut format = "text";
    let mut data_profile_file: Option<&str> = None;
    let mut rules_file: Option<&str> = None;
    let mut fail_on: Option<RiskSeverity> = None;
    let mut framework = "beam";

    // Parse options
    let mut i = 1;
    while i < args.len() {
        match args[i] {
            "--format" => {
                if i + 1 < args.len() {
                    format = args[i + 1];
                    if !matches!(format, "text" | "json") {
                        eprintln!(
                            "Invalid --format value '{}'. Expected one of: text, json",
                            format
                        );
                        std::process::exit(EXIT_ERROR);
                    }
                    i += 2;
                } else {
                    eprintln!("--format requires a value");
                    std::process::exit(EXIT_ERROR);
                }
            }
            "--framework" => {
                if i + 1 < args.len() {
                    framework = args[i + 1];
                    if !matches!(framework, "beam" | "flink" | "spark") {
                        eprintln!(
                            "Invalid --framework value '{}'. Expected one of: beam, flink, spark",
                            framework
                        );
                        std::process::exit(EXIT_ERROR);
                    }
                    i += 2;
                } else {
                    eprintln!("--framework requires a value (beam|flink|spark)");
                    std::process::exit(EXIT_ERROR);
                }
            }
            "--data-profile" => {
                if i + 1 < args.len() {
                    data_profile_file = Some(args[i + 1]);
                    i += 2;
                } else {
                    eprintln!("--data-profile requires a file path");
                    std::process::exit(EXIT_ERROR);
                }
            }
            "--rules" => {
                if i + 1 < args.len() {
                    rules_file = Some(args[i + 1]);
                    i += 2;
                } else {
                    eprintln!("--rules requires a file path");
                    std::process::exit(EXIT_ERROR);
                }
            }
            "--fail-on" => {
                if i + 1 < args.len() {
                    match parse_severity(args[i + 1]) {
                        Some(sev) => fail_on = Some(sev),
                        None => {
                            eprintln!(
                                "Invalid --fail-on value '{}'. Expected one of: info, low, medium, high, critical",
                                args[i + 1]
                            );
                            std::process::exit(EXIT_ERROR);
                        }
                    }
                    i += 2;
                } else {
                    eprintln!(
                        "--fail-on requires a severity value (info|low|medium|high|critical)"
                    );
                    std::process::exit(EXIT_ERROR);
                }
            }
            other => {
                // Never skip it: a misspelt --fail-on would turn the gate off.
                eprintln!("Unknown argument: {}", other);
                std::process::exit(EXIT_ERROR);
            }
        }
    }

    // Read pipeline file
    let mut pipeline_code = String::new();
    if let Err(e) =
        fs::File::open(pipeline_file).and_then(|mut f| f.read_to_string(&mut pipeline_code))
    {
        eprintln!("Error reading pipeline file '{}': {}", pipeline_file, e);
        std::process::exit(EXIT_ERROR);
    }

    // Parse data profile if provided
    let data_profile = if let Some(profile_file) = data_profile_file {
        let mut profile_json = String::new();
        if let Err(e) =
            fs::File::open(profile_file).and_then(|mut f| f.read_to_string(&mut profile_json))
        {
            eprintln!("Error reading data profile file '{}': {}", profile_file, e);
            std::process::exit(EXIT_ERROR);
        }

        match serde_json::from_str::<DataProfile>(&profile_json) {
            Ok(profile) => Some(profile),
            Err(e) => {
                eprintln!("Error parsing data profile JSON: {}", e);
                std::process::exit(EXIT_ERROR);
            }
        }
    } else {
        None
    };

    // Load rules file if provided. Flink has no rules-driven analyzers yet
    // (its suite is checkpointing/state-backend/watermark, not the
    // pattern/threshold-driven analyzers rules.rs externalizes), so
    // `--rules` with `--framework flink` is accepted but has no effect.
    if rules_file.is_some() && framework == "flink" {
        eprintln!(
            "Warning: --rules has no effect with --framework flink \
             (Flink's analyzer suite has no rule-driven thresholds)."
        );
    }
    let rules = if let Some(path) = rules_file {
        match RulesConfig::load_from_file(std::path::Path::new(path)) {
            Ok(r) => r,
            Err(e) => {
                eprintln!("Error loading rules file '{}': {}", path, e);
                std::process::exit(EXIT_ERROR);
            }
        }
    } else {
        RulesConfig::default()
    };

    // Run analysis
    let analysis: anyhow::Result<Vec<AnalysisResult>> = match framework {
        "flink" => analyze_flink_pipeline(&pipeline_code, data_profile),
        "spark" => analyze_spark_pipeline_with_rules(&pipeline_code, data_profile, &rules),
        _ => analyze_pipeline_with_rules(&pipeline_code, data_profile, &rules),
    };

    match analysis {
        Ok(results) => {
            let output = match format {
                "json" => JsonReporter.format(&results),
                _ => TextReporter.format(&results),
            };
            println!("{}", output);

            if let Some(threshold) = fail_on {
                let threshold_score = threshold.score();
                let breached = results
                    .iter()
                    .flat_map(|r| r.findings.iter())
                    .any(|f| f.severity.score() >= threshold_score);

                if breached {
                    eprintln!(
                        "\n--fail-on {}: at least one finding meets or exceeds this severity.",
                        args_fail_on_display(threshold)
                    );
                    std::process::exit(EXIT_VIOLATION);
                }
            }
        }
        Err(e) => {
            eprintln!("Analysis failed: {}", e);
            std::process::exit(EXIT_ERROR);
        }
    }
}

fn args_fail_on_display(sev: RiskSeverity) -> &'static str {
    match sev {
        RiskSeverity::Info => "info",
        RiskSeverity::Low => "low",
        RiskSeverity::Medium => "medium",
        RiskSeverity::High => "high",
        RiskSeverity::Critical => "critical",
    }
}

fn print_help() {
    println!(
        r#"PyBeamGuard v{VERSION} - Apache Beam & Dataflow Analysis Platform

USAGE:
    pybeamguard <COMMAND> [OPTIONS]

COMMANDS:
    analyze             Analyze a Beam pipeline
    version             Show version and exit
    help                Show this help message

OPTIONS for 'analyze':
    <pipeline.py>           Path to pipeline source file (required)
    --framework FRAMEWORK   Pipeline framework: beam (default), flink, or spark
    --data-profile FILE     Path to data profile JSON file (optional)
    --rules FILE            Path to a YAML rules file overriding analyzer
                             thresholds/patterns (optional; beam and spark
                             only, see RULES FILE FORMAT below)
    --format FORMAT         Output format: text (default) or json
    --fail-on SEVERITY      Exit 1 if any finding is >= this severity
                             (info|low|medium|high|critical)

EXIT CODES:
    0    the analysis completed and nothing reached --fail-on
    1    at least one finding reached --fail-on
    2    no verdict: bad usage, or an input that is missing or unreadable

EXAMPLES:
    # Analyze a Beam pipeline
    pybeamguard analyze pipeline.py

    # Analyze a PyFlink pipeline (checkpointing, state backend, watermarks)
    pybeamguard analyze streaming_job.py --framework flink

    # Analyze a PySpark pipeline (shuffle partitions, joins, streaming)
    pybeamguard analyze etl.py --framework spark

    # With data profile
    pybeamguard analyze pipeline.py --data-profile profile.json

    # With custom rule thresholds
    pybeamguard analyze pipeline.py --rules rules.yaml

    # JSON output
    pybeamguard analyze pipeline.py --format json

    # CI gating: fail the build on critical findings
    pybeamguard analyze pipeline.py --fail-on critical

DATA PROFILE FORMAT:
    {{
        "estimated_throughput_per_sec": 10000,
        "average_element_size_bytes": 500,
        "key_cardinality": 50000,
        "estimated_state_size_gb": 5.0
    }}

RULES FILE FORMAT (all sections/fields optional; omitted ones keep their
built-in default):
    hotkey:
      high_risk_patterns: ["customer", "tenant"]
      medium_risk_patterns: ["hour", "day"]
      low_cardinality_threshold: 1000
      high_cardinality_downgrade_threshold: 100000
    cost:
      dataflow_shuffle_cost_per_gb: 0.30
      worker_machine_cost_per_hour: 0.35
      persistent_disk_cost_per_gb_month: 0.04
    spark_join:
      high_risk_patterns: ["customer", "tenant"]
      broadcast_threshold_high_risk_bytes: 1073741824
      low_cardinality_threshold: 1000
      high_cardinality_downgrade_threshold: 100000
    state:
      large_measured_state_size_gb: 500.0
"#
    );
}
