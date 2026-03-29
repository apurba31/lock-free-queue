//! Lock-free FIFO queue (Michael & Scott) with explicit [`AtomicPtr`] and [`Ordering`].
//!
//! ## Architecture (see module-level docs on [`queue::LockFreeQueue`])
//!
//! Safe memory reclamation uses [`crossbeam_epoch`] so freed nodes are not immediately
//! reused while another thread may still read them — addressing the **ABA problem**
//! for the free list / allocator.

pub mod queue;

pub use queue::LockFreeQueue;
