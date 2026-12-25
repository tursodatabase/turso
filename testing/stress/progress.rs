use indicatif::{ProgressBar, ProgressStyle};

/// The progress bar of a run in the local mode. One tick is one test command
/// that ended.
#[derive(Clone)]
pub(crate) struct Progress {
    progress_bar: ProgressBar,
}

impl Progress {
    pub(crate) fn new(num_ticks: usize) -> Self {
        let progress_bar = ProgressBar::new(num_ticks as u64);
        progress_bar.set_style(
            ProgressStyle::default_bar()
                .template(
                    "[{elapsed_precise}] {bar:40.cyan/blue} {pos:>7}/{len:7} ({percent}%) {msg}",
                )
                .unwrap()
                .progress_chars("##-"),
        );
        progress_bar.set_message("running test commands...");
        Self { progress_bar }
    }

    pub(crate) fn tick(&self) {
        self.progress_bar.inc(1);
    }

    pub(crate) fn finish(&self) {
        self.progress_bar.finish_with_message("done");
    }
}
