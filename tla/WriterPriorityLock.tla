-------------------------- MODULE WriterPriorityLock --------------------------
\* SHM-RS M2 写优先公平锁状态机。
\* 未经 TLC 验证，仅作模型 + property test 同构参照。

EXTENDS Naturals

CONSTANT Readers, Writers

VARIABLES owner, depth, writers_waiting, readers_waiting

vars == <<owner, depth, writers_waiting, readers_waiting>>

\* 0 表示空闲；否则为读者或写者线程。
Threads == {0} \cup Readers \cup Writers

TypeInvariant ==
    /\ owner \in Threads
    /\ depth \in Nat
    /\ writers_waiting \in Nat
    /\ readers_waiting \in Nat

\* Safety：重入深度非负。
ReentrantSafe == depth >= 0

\* Safety：读者仅在无等待写者时持有锁（写优先）。
ReaderOnlyWhenNoWaitingWriters ==
    (owner \in Readers) => (writers_waiting = 0)

\* 写者侧无饿死（公平性）：等待中的写者最终获得锁。
WriterNoStarvation ==
    [](writers_waiting > 0 => <>(owner \in Writers))

Init ==
    /\ owner = 0
    /\ depth = 0
    /\ writers_waiting = 0
    /\ readers_waiting = 0

\* 空闲时：写者无条件入场；读者仅当无等待写者入场。
WriterAcquires ==
    /\ owner = 0
    /\ owner' \in Writers
    /\ depth' = 1
    /\ writers_waiting' = writers_waiting
    /\ readers_waiting' = readers_waiting

ReaderAcquires ==
    /\ owner = 0
    /\ writers_waiting = 0
    /\ owner' \in Readers
    /\ depth' = 1
    /\ writers_waiting' = writers_waiting
    /\ readers_waiting' = readers_waiting

WriterWaits ==
    /\ owner \in Readers
    /\ owner' = owner
    /\ depth' = depth
    /\ writers_waiting' = writers_waiting + 1
    /\ readers_waiting' = readers_waiting

Release ==
    /\ owner # 0
    /\ depth > 0
    /\ depth' = depth - 1
    /\ owner' = IF depth' = 0 THEN 0 ELSE owner
    /\ UNCHANGED <<writers_waiting, readers_waiting>>

Next == WriterAcquires \/ ReaderAcquires \/ WriterWaits \/ Release

Spec == Init /\ [][Next]_vars

=============================================================================
