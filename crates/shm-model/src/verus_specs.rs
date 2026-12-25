//! shm-model 的 spec 模块：仅由 verifier 编译，编译后为空。外部类型/函数的 spec、
//! 多个文件共享的 spec 函数与引理在此声明（每个 spec 都是假设，直接在其上写
//! `// TRUSTED: <理由>`）。本文件按 shm-core 同构，供后续 lemma 声明。

use vstd::prelude::*;

verus! {} // verus!
