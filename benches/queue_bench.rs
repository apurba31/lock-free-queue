use criterion::{black_box, criterion_group, criterion_main, Criterion};
use lockfreequeue::LockFreeQueue;
use std::sync::Arc;
use std::thread;

fn bench_push_pop(c: &mut Criterion) {
    c.bench_function("lockfree_push_pop_single_thread", |b| {
        b.iter(|| {
            let q = LockFreeQueue::new();
            for i in 0..256 {
                q.push(black_box(i));
            }
            for _ in 0..256 {
                black_box(q.pop());
            }
        });
    });
}

fn bench_mpsc(c: &mut Criterion) {
    c.bench_function("lockfree_mpsc_4_threads", |b| {
        b.iter(|| {
            let q = Arc::new(LockFreeQueue::new());
            let mut handles = vec![];
            for _ in 0..4 {
                let q = Arc::clone(&q);
                handles.push(thread::spawn(move || {
                    for i in 0..500 {
                        q.push(i);
                    }
                }));
            }
            for h in handles {
                h.join().unwrap();
            }
            let mut n = 0usize;
            while n < 2000 {
                if q.pop().is_some() {
                    n += 1;
                }
            }
            black_box(n);
        });
    });
}

criterion_group!(benches, bench_push_pop, bench_mpsc);
criterion_main!(benches);
