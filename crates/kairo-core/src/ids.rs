use ulid::Ulid;

fn prefixed(prefix: &str) -> String {
    format!("{prefix}{}", Ulid::new())
}

pub fn new_event_id() -> String {
    prefixed("evt_")
}

pub fn new_run_id() -> String {
    prefixed("run_")
}

pub fn new_memory_id() -> String {
    prefixed("mem_")
}

pub fn new_schedule_id() -> String {
    prefixed("sch_")
}

pub fn new_thread_id() -> String {
    prefixed("thr_")
}

pub fn new_watcher_id() -> String {
    prefixed("wat_")
}

pub fn new_source_id() -> String {
    prefixed("src_")
}

pub fn new_run_token() -> String {
    format!("rt_{}{}", Ulid::new(), Ulid::new())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn assert_unique(prefix: &str, ids: &[String]) {
        assert!(ids.iter().all(|id| id.starts_with(prefix)));
        let mut sorted = ids.to_vec();
        sorted.sort();
        sorted.dedup();
        assert_eq!(sorted.len(), ids.len(), "duplicate identifiers");
    }

    #[test]
    fn ids_are_prefixed_and_unique() {
        let events: Vec<String> = (0..64).map(|_| new_event_id()).collect();
        assert_unique("evt_", &events);

        let runs: Vec<String> = (0..64).map(|_| new_run_id()).collect();
        assert_unique("run_", &runs);

        let memories: Vec<String> = (0..64).map(|_| new_memory_id()).collect();
        assert_unique("mem_", &memories);

        let schedules: Vec<String> = (0..64).map(|_| new_schedule_id()).collect();
        assert_unique("sch_", &schedules);

        let threads: Vec<String> = (0..64).map(|_| new_thread_id()).collect();
        assert_unique("thr_", &threads);

        let watchers: Vec<String> = (0..64).map(|_| new_watcher_id()).collect();
        assert_unique("wat_", &watchers);

        let sources: Vec<String> = (0..64).map(|_| new_source_id()).collect();
        assert_unique("src_", &sources);
    }

    #[test]
    fn run_token_concatenates_two_ulids() {
        let token = new_run_token();
        assert!(token.starts_with("rt_"));

        assert_eq!(token.len(), 3 + 26 + 26);
        assert_ne!(token, new_run_token());
    }
}
