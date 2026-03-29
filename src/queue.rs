//! # Architect: Michael & Scott lock-free FIFO (MPMC)
//!
//! ## Node structure
//! - Singly linked list; each [`Node`] holds `next: AtomicPtr<Node<T>>` and a `value` slot.
//! - A **sentinel** head node (dummy) has no user value; logical front is `head->next`.
//!
//! ## Head / tail invariants
//! - `head` points to a node that is **logically consumed** (dummy or former front after `pop`).
//! - `tail` points to the **last** node in the list (or lags behind; enqueuers help advance it).
//! - The list is never empty of the sentinel: `head` and `tail` are always non-null.
//!
//! ## ABA problem
//! Without safe reclamation, a freed node's address could be reused while another thread still
//! believes an old `AtomicPtr` comparison is valid, breaking list integrity. We **defer** freeing
//! with [`crossbeam_epoch::Guard::defer`] so no thread reads through a pointer to reclaimed memory.
//!
//! ## Memory ordering (why Acquire / Release / SeqCst)
//! - **Acquire** loads: observe the **release sequence** that published list edges or `tail`.
//! - **Release** stores/CAS success: **publish** a new list edge or `tail` for other threads.
//! - **AcqRel** on `head` CAS during `pop`: this thread **consumes** prior publishers (Acquire)
//!   and **publishes** the new head (Release) in one atomic step.
//! - **SeqCst** on `tail.compare_exchange` when helping or finishing enqueue: optional stricter
//!   global ordering with other `SeqCst` ops (here: `operation_epoch` counter) so debug/metrics
//!   and tail movement have a single total order across cores (see `AtomicU64` below). On common
//!   TSO machines (x86) this often matches `AcqRel` behavior, but the C++ / Rust memory model
//!   still distinguishes them for portability.

use std::mem::MaybeUninit;
use std::ptr;
use std::sync::atomic::{AtomicPtr, AtomicU64, Ordering};
use std::sync::Arc;

use crossbeam_epoch as epoch;

/// List node: `next` is the lock-free link; `value` is only read for the node that is
/// `head->next` at the moment a consumer wins the `head` CAS.
pub struct Node<T> {
    pub next: AtomicPtr<Node<T>>,
    /// Only valid to read after a successful dequeue CAS on the **predecessor** head node,
    /// and only for the node that was `head->next` (not the initial dummy).
    pub value: MaybeUninit<T>,
}

impl<T> Node<T> {
    fn dummy() -> Self {
        Self {
            next: AtomicPtr::new(ptr::null_mut()),
            value: MaybeUninit::uninit(),
        }
    }

    fn new(value: T) -> Self {
        Self {
            next: AtomicPtr::new(ptr::null_mut()),
            value: MaybeUninit::new(value),
        }
    }
}

/// Lock-free multi-producer multi-consumer queue.
///
/// `T: Send + 'static`: values cross threads; epoch-deferred drops run later on an arbitrary
/// thread and must not borrow non-static data.
pub struct LockFreeQueue<T: Send + 'static> {
    head: AtomicPtr<Node<T>>,
    tail: AtomicPtr<Node<T>>,
    /// Incremented with `SeqCst` on each successful push/pop so tooling can reason about a
    /// single total order of successful operations (pairs well with `SeqCst` tail CAS below).
    operation_epoch: AtomicU64,
}

unsafe impl<T: Send> Send for LockFreeQueue<T> {}
unsafe impl<T: Send> Sync for LockFreeQueue<T> {}

impl<T: Send + 'static> LockFreeQueue<T> {
    /// Creates an empty queue: one sentinel node, `head` == `tail` == sentinel.
    pub fn new() -> Self {
        let sentinel = Box::into_raw(Box::new(Node::dummy()));
        Self {
            head: AtomicPtr::new(sentinel),
            tail: AtomicPtr::new(sentinel),
            operation_epoch: AtomicU64::new(0),
        }
    }

    /// Enqueue `value`. Uses **Release** on the link CAS to publish the new node to consumers;
    /// **Acquire** on `tail` / `next` loads to see prior publishers; **SeqCst** on tail swing
    /// (and operation counter) for the global-order teaching point.
    pub fn push(&self, value: T) {
        let new_node = Box::into_raw(Box::new(Node::new(value)));

        let guard = epoch::pin();

        loop {
            // Acquire: if we observe `t`, we must see stores that happened before `tail` was
            // published by another enqueuer/dequeuer help.
            let t = self.tail.load(Ordering::Acquire);
            let t_ref = unsafe { &*t };

            // Acquire: `t.next` was written with Release when the successor was linked.
            let next = t_ref.next.load(Ordering::Acquire);

            // Help fix a lagging `tail` before we try to link at the end.
            if !next.is_null() {
                let _ = self
                    .tail
                    .compare_exchange(t, next, Ordering::SeqCst, Ordering::Acquire);
                continue;
            }

            // Release: successful CAS publishes `new_node` as the successor of `t`.
            match t_ref.next.compare_exchange(
                ptr::null_mut(),
                new_node,
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    // SeqCst + Acquire failure: strong global ordering for `tail` advance vs.
                    // `operation_epoch` and other SeqCst loads in metrics/debug paths.
                    let _ = self.tail.compare_exchange(
                        t,
                        new_node,
                        Ordering::SeqCst,
                        Ordering::Acquire,
                    );
                    self.operation_epoch.fetch_add(1, Ordering::SeqCst);
                    drop(guard);
                    return;
                }
                Err(_) => continue,
            }
        }
    }

    /// Dequeue front element if any. Uses **Acquire** on pointer loads; **AcqRel** on `head`
    /// CAS (consume published list + publish new head).
    pub fn pop(&self) -> Option<T> {
        let guard = epoch::pin();

        loop {
            let h = self.head.load(Ordering::Acquire);
            let t = self.tail.load(Ordering::Acquire);
            let h_ref = unsafe { &*h };

            let next = h_ref.next.load(Ordering::Acquire);

            if ptr::eq(h, t) {
                if next.is_null() {
                    drop(guard);
                    return None;
                }
                // Tail fell behind; help move it — Release publishes updated tail.
                let _ = self
                    .tail
                    .compare_exchange(t, next, Ordering::Release, Ordering::Relaxed);
            } else {
                if next.is_null() {
                    // Consistent empty state (or racing enqueue); retry.
                    continue;
                }

                // Read value from `next` before we publish new head — after CAS, `next` becomes
                // head and its value slot must be treated as moved-out.
                let value = unsafe { (*next).value.assume_init_read() };

                // AcqRel: Acquire — see enqueuer's Release on `next`; Release — publish new head.
                match self
                    .head
                    .compare_exchange(h, next, Ordering::AcqRel, Ordering::Acquire)
                {
                    Ok(_) => {
                        let to_free = h as usize;
                        guard.defer(move || unsafe {
                            drop(Box::from_raw(to_free as *mut Node<T>));
                        });
                        self.operation_epoch.fetch_add(1, Ordering::SeqCst);
                        drop(guard);
                        return Some(value);
                    }
                    Err(_) => {
                        // Lost race: value was moved out with `assume_init_read`; put it back.
                        unsafe {
                            (*next).value.write(value);
                        }
                    }
                }
            }
        }
    }

    /// Not linearizable; useful for tests / heuristics. Uses **SeqCst** on all loads so the
    /// three observations have one total order with `operation_epoch` and tail updates.
    pub fn is_empty(&self) -> bool {
        let h = self.head.load(Ordering::SeqCst);
        let t = self.tail.load(Ordering::SeqCst);
        let n = unsafe { (*h).next.load(Ordering::SeqCst) };
        ptr::eq(h, t) && n.is_null()
    }

    /// Monotonic successful push/pop count (each +1). `SeqCst` read for total order with other SeqCst ops.
    pub fn operation_epoch(&self) -> u64 {
        self.operation_epoch.load(Ordering::SeqCst)
    }

    /// Share queue across threads (`Arc`).
    pub fn new_arc() -> Arc<Self> {
        Arc::new(Self::new())
    }
}

impl<T: Send + 'static> Drop for LockFreeQueue<T> {
    fn drop(&mut self) {
        while self.pop().is_some() {}
        let h = *self.head.get_mut();
        let t = *self.tail.get_mut();
        debug_assert_eq!(h, t, "after drain, head and tail must match");
        if !h.is_null() {
            unsafe {
                drop(Box::from_raw(h));
            }
        }
    }
}

impl<T: Send + 'static> Default for LockFreeQueue<T> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn single_thread_fifo() {
        let q = LockFreeQueue::new();
        q.push(1);
        q.push(2);
        assert_eq!(q.pop(), Some(1));
        assert_eq!(q.pop(), Some(2));
        assert_eq!(q.pop(), None);
    }

    #[test]
    fn mpmc_many_producers_one_consumer() {
        const PRODUCERS: usize = 8;
        const PER: usize = 5_000;
        let q = Arc::new(LockFreeQueue::new());
        let barrier = Arc::new(Barrier::new(PRODUCERS + 1));
        let mut handles = vec![];

        for p in 0..PRODUCERS {
            let q = Arc::clone(&q);
            let b = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                b.wait();
                for i in 0..PER {
                    q.push((p, i));
                }
            }));
        }

        let q_cons = Arc::clone(&q);
        let b_cons = Arc::clone(&barrier);
        let consumer = thread::spawn(move || {
            b_cons.wait();
            let mut count = 0usize;
            while count < PRODUCERS * PER {
                if q_cons.pop().is_some() {
                    count += 1;
                } else {
                    thread::yield_now();
                }
            }
            count
        });

        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(consumer.join().unwrap(), PRODUCERS * PER);
    }

    #[test]
    fn contention_pop_spin_then_empty() {
        let q = Arc::new(LockFreeQueue::new());
        let q2 = Arc::clone(&q);
        let t = thread::spawn(move || {
            let mut got = 0u32;
            let start = std::time::Instant::now();
            while start.elapsed() < Duration::from_millis(200) {
                if q2.pop().is_some() {
                    got += 1;
                } else {
                    thread::yield_now();
                }
            }
            got
        });
        for i in 0..1000 {
            q.push(i);
        }
        thread::sleep(Duration::from_millis(50));
        let _ = t.join();
    }
}
