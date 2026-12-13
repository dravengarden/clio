use std::{
    alloc::{GlobalAlloc, Layout, System},
    hint::black_box,
    sync::atomic::{AtomicUsize, Ordering},
};
struct Counting;
static CALLS: AtomicUsize = AtomicUsize::new(0);
// SAFETY: all allocation operations forward the original pointer and layout unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        CALLS.fetch_add(1, Ordering::Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) }
    }
}
#[global_allocator]
static ALLOC: Counting = Counting;

#[test]
fn warmed_live_dispatch_does_not_allocate() {
    use clio_compute::{ComputeConfig, EvalContext, Signal};
    use clio_core::{Definition, LogRecord};
    use serde_json::json;
    let config: ComputeConfig = serde_json::from_value(json!({"rules":[{
    "version":1,"id":"sample","input":"log","step_ms":1000,"group_by":"key",
    "fields":{"key":{"attr":"service","type":"string"},"n":{"attr":"attributes.n","type":"int"}},
    "select":"key.startsWith('ex') && n > 0","reduce":{"s":{"op":"sum","expr":"n * 2"}},
    "windows":{"w":{"width_ms":5000}},"when":"w_s > 0"
    }]}))
    .unwrap();
    let mut live = clio_cel::live(&config, 0).unwrap();
    let mut row = LogRecord::default().to_row(Some(&Definition::service("example")));
    row.fields.insert("n".into(), json!(42));
    let ctx = EvalContext {
        event_time: 0,
        receive_time: 1,
        evaluation_time: 2,
    };
    live.push(Signal::Log, ctx, &row, None, None);
    let before = CALLS.load(Ordering::Relaxed);
    for _ in 0..10000 {
        live.push(Signal::Log, ctx, black_box(&row), None, None);
    }
    assert_eq!(CALLS.load(Ordering::Relaxed), before);
}
