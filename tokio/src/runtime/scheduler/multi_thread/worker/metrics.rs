use super::Shared;

impl Shared {
    pub(crate) fn injection_queue_depth(&self) -> usize {
        #[cfg(feature = "rt-custom-scheduler")]
        if let Some(custom) = &self.custom {
            return custom
                .scheduler
                .upgrade()
                .map_or(0, |s| s.queue_depth(None));
        }
        self.inject.len()
    }
}

cfg_unstable_metrics! {
    impl Shared {
        pub(crate) fn worker_local_queue_depth(&self, worker: usize) -> usize {
            // Validate the index even if the policy is gone or ignores it.
            let remote = &self.remotes[worker];
            #[cfg(feature = "rt-custom-scheduler")]
            if let Some(custom) = &self.custom {
                return custom.scheduler.upgrade().map_or(0, |s| s.queue_depth(Some(worker)));
            }
            remote.steal.len()
        }
    }
}
