mod json;
mod pretty;

use crate::parser::ast::DatabaseConfig;
use crate::runner::{FileResult, IssueEnds, RunSummary, TestOutcome, TestResult};
use std::path::Path;

/// Output format trait
pub trait OutputFormat {
    /// Write a test that the run selected, before any test runs
    fn write_planned(
        &mut self,
        file: &Path,
        name: &str,
        database: &DatabaseConfig,
        issue_ends: Option<&IssueEnds>,
    );

    /// Write results for a single test (for streaming output)
    fn write_test(&mut self, result: &TestResult);

    /// Write results for a completed file
    fn write_file(&mut self, result: &FileResult);

    /// Write the final summary
    fn write_summary(&mut self, summary: &RunSummary);

    /// Flush any buffered output
    fn flush(&mut self);
}

/// Available output formats
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Format {
    Pretty,
    Json,
    /// One JSON line for each selected test and each result, for the parent of
    /// an isolated run. `-o` cannot select it.
    JsonLines,
}

impl std::str::FromStr for Format {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "pretty" => Ok(Format::Pretty),
            "json" => Ok(Format::Json),
            _ => Err(format!("unknown output format: {s}")),
        }
    }
}

/// Create an output formatter for the given format
pub fn create_output(format: Format) -> Box<dyn OutputFormat> {
    match format {
        Format::Pretty => Box::new(pretty::PrettyOutput::new()),
        Format::Json => Box::new(json::JsonOutput::new()),
        Format::JsonLines => Box::new(json::JsonLinesOutput),
    }
}

/// Helper to get outcome symbol for display
fn outcome_symbol(outcome: &TestOutcome) -> &'static str {
    match outcome {
        TestOutcome::Passed | TestOutcome::KnownIssue { .. } => "PASS",
        TestOutcome::Failed { .. } => "FAIL",
        TestOutcome::Skipped { .. } => "SKIP",
        TestOutcome::Error { .. } => "ERROR",
        TestOutcome::SnapshotNew { .. } => "NEW",
        TestOutcome::SnapshotUpdated { .. } => "UPDATED",
        TestOutcome::SnapshotMismatch { .. } => "MISMATCH",
    }
}
