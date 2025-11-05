use std::marker::PhantomData;
use std::sync::atomic::Ordering;
use std::{ops::Index, sync::atomic::AtomicPtr, thread};

const CONTENTION_THRESHOLD: usize = 0;
const RETRY_THRESHOLD: usize = 12;

pub struct Contention;

pub struct ContentionCounter(usize);

impl ContentionCounter {
    pub fn detect(&mut self) -> Result<(), Contention> {
        self.0 += 1;
        if self.0 < CONTENTION_THRESHOLD {
            Ok(())
        } else {
            Err(Contention)
        }
    }
    pub fn use_slow_path(&self) -> bool {
        self.0 < RETRY_THRESHOLD
    }
}

pub trait CasDescriptor {
    fn cas_describer(&self) -> Result<(), ()>;
}

pub trait CasDescriptors<D>: Index<usize, Output = D>
where
    D: CasDescriptor,
{
    fn len(&self) -> usize;
}

// lock-free algorithm
pub trait LockFreeSimulator {
    type Input: Clone;
    type Output: Clone;
    type CasDescriptor: CasDescriptor;
    type CasDescriptors: CasDescriptors<Self::CasDescriptor> + Clone;

    fn cas_generater(
        &self,
        op: &Self::Input,
        contention: &mut ContentionCounter,
    ) -> Result<Self::CasDescriptors, Contention>;
    fn cas_wrap_up(
        &self,
        perform: &Self::CasDescriptors,
        executed: Result<(), usize>,
        contention: &mut ContentionCounter,
    ) -> Result<Option<Self::Output>, Contention>;
}

pub enum OperationState<LFS: LockFreeSimulator> {
    PreCas,
    ExecCas(LFS::CasDescriptors),
    PostCas(LFS::CasDescriptors, Result<(), usize>),
    Completed(LFS::Output),
}

struct OperationRecord<LFS: LockFreeSimulator> {
    owner: thread::ThreadId,
    state: OperationState<LFS>,
    input: LFS::Input,
    // cas_list: LFS::CasDescriptors,
    // completed: bool,
    // at: usize,
}

impl<LFS: LockFreeSimulator> Clone for OperationRecord<LFS>
where
    LFS::Input: Clone,
    LFS::Output: Clone,
    LFS::CasDescriptors: Clone,
{
    fn clone(&self) -> Self {
        Self {
            owner: self.owner,
            state: self.state,
            input: self.input.clone(),
            // cas_list: self.cas_list,
        }
    }
}

pub struct OperationRecordBox<LFS: LockFreeSimulator> {
    val: AtomicPtr<OperationRecord<LFS>>,
}

pub struct HelperQueue<LFS> {
    op: PhantomData<LFS>,
}

impl<LFS: LockFreeSimulator> HelperQueue<LFS> {
    fn enqueue(&mut self, helper: *const OperationRecordBox<LFS>) {
        let _ = helper;
        todo!()
    }
    fn peek(&self) -> Option<*const OperationRecordBox<LFS>> {
        None
    }
    fn try_move_front(&mut self, front: *const OperationRecordBox<LFS>) -> Result<(), ()> {
        let _ = front;
        todo!()
    }
}

// wait-free data structure using lock-free algorithm
pub struct WaitFreeHandler<LFS: LockFreeSimulator> {
    algorithm: LFS,
    helper: HelperQueue<LFS>,
}

// capture context for cas invocation
impl<LFS: LockFreeSimulator> WaitFreeHandler<LFS> {
    fn cas_executor(
        &self,
        descriptors: &LFS::CasDescriptors,
        contention: &mut ContentionCounter,
    ) -> Result<(), usize> {
        let length = descriptors.len();
        for i in 0..length {
            if descriptors[i].cas_describer().is_err() {
                contention.detect();
                return Err(i);
            }
        }
        Ok(())
    }

    fn run(&mut self, op: LFS::Input) -> LFS::Output {
        // fast track can help out
        for retry in 0.. {
            if fast {
                let help = /* helper */ true;
                if help {
                    self.helper();
                } else {
                    // helping more
                };
            }
            let mut contention = ContentionCounter(0);
            let cases = self.algorithm.cas_generater(&op, &mut contention);
            if contention.use_slow_path() {
                break;
            }
            let res = self.cas_executor(&cases, &mut contention);
            if contention.use_slow_path() {
                break;
            }
            match self.algorithm.cas_wrap_up(&cases, res, &mut contention) {
                Ok(outcome) => return outcome,
                Err(_) => {}
            }
            if contention.use_slow_path() {
                break;
            }
            if retry > RETRY_THRESHOLD {
                break;
            }
        }
        let orb = OperationRecordBox {
            val: AtomicPtr::new(Box::into_raw(Box::new(OperationRecord {
                owner: thread::current().id(),
                state: OperationState::PreCas,
                input: op,
                // cas_list: LFS::CasDescriptors,
            }))),
        };
        self.helper.enqueue(&orb);
        loop {
            let or = unsafe { &*orb.val.load(Ordering::SeqCst) };
            if let OperationState::Completed(t) = or.state {
                break t;
            } else {
                self.helper()
            }
        }
    }

    fn helper(&self) {
        if let Some(help) = self.helper.peek() {
            self.help_exit(unsafe { &*help });
        }
    }
    // on return orb not in helper queue
    fn help_exit(&self, orb: &OperationRecordBox<LFS>) {
        loop {
            let or = unsafe { &*orb.val.load(Ordering::SeqCst) };
            let updated_or = match &or.state {
                OperationState::Completed(..) => {
                    let _ = self.helper.try_move_front(orb);
                    return;
                }
                OperationState::PreCas => {
                    let cas_list = match self
                        .algorithm
                        .cas_generater(&or.input, &mut ContentionCounter(0))
                    {
                        Ok(cas_list) => cas_list,
                        Err(Contention) => continue,
                    };
                    Box::new(OperationRecord {
                        owner: or.owner.clone(),
                        state: OperationState::ExecCas(cas_list),
                        input: or.input.clone(),
                    })
                }
                OperationState::ExecCas(cas_list) => {
                    let outcome = self.cas_executor(cas_list, &mut ContentionCounter(0));
                    Box::new(OperationRecord {
                        owner: or.owner.clone(),
                        state: OperationState::ExecCas(cas_list),
                        input: or.input.clone(),
                    })
                }
                OperationState::PostCas(cast_list, outcome) => {
                    match self
                        .algorithm
                        .cas_wrap_up(cast_list, *outcome, &mut ContentionCounter(0))
                    {
                        Ok(Some(res)) => {
                            Box::new(OperationRecord {
                                owner: or.owner.clone(),
                                state: OperationState::ExecCas(cast_list),
                                input: or.input.clone(),
                            });
                        }
                        Ok(None) => {
                            Box::new(OperationRecord {
                                owner: or.owner.clone(),
                                state: OperationState::PreCas,
                                input: or.input.clone(),
                            });
                        }
                        Err(Contention) => {
                            continue;
                        }
                    }
                    let updated_or = Box::into_raw(updated_or);
                    if orb
                        .val
                        .compare_exchange_weak(
                            or as *const OperationRecord<_> as *mut OperationRecord<_>,
                            updated_or,
                            Ordering::SeqCst,
                            Ordering::Relaxed,
                        )
                        .is_err()
                    {
                        let _ = unsafe { Box::from_raw(updated_or) };
                    }
                }
            };
        }
    }
}
