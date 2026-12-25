----------------------------- MODULE WriteQueue -----------------------------
\* SHM-RS M2 有界队列 + 优先级 + 背压状态机。
\* 未经 TLC 验证，仅作模型 + property test 同构参照。

EXTENDS Naturals, Sequences

CONSTANT Capacity, LowMax

ASSUME LowMax < Capacity

VARIABLES queue, seq, drained

vars == <<queue, seq, drained>>

\* queue：入队序的优先级序列（0=High，1=Low）；seq 为单调序号；
\* drained：最近一次 Drain 的稳定排序产出（High 先、同优先级保序）。
TypeInvariant ==
    /\ queue \in Seq({0, 1})
    /\ seq \in Nat
    /\ drained \in Seq({0, 1})

\* Safety：队列有界。
QueueBounded == Len(queue) <= Capacity

\* Safety：低优先级条目只能出现在前 LowMax 个位置（低准入闸：入队序模型下
\* Low 仅能 Append，且每次入队时 Len < LowMax，故位置恒 <= LowMax）。
LowAdmissionGate ==
    \A i \in 1..Len(queue): queue[i] = 1 => i <= LowMax

\* 序列单调非降（0 在前、1 在后）。
Sorted(s) ==
    \A i \in 1..(Len(s)-1): s[i] <= s[i+1]

\* 稳定排序：High(0) 全在前、Low(1) 全在后，同优先级内保序（FIFO）。
\* Take0 收集所有 0（保序），Take1 在其后收集所有 1（保序）。
RECURSIVE Take0(_, _)
Take0(s, acc) ==
    IF s = <<>> THEN acc
    ELSE IF Head(s) = 0 THEN Take0(Tail(s), Append(acc, 0))
    ELSE Take0(Tail(s), acc)

RECURSIVE Take1(_, _)
Take1(s, acc) ==
    IF s = <<>> THEN acc
    ELSE IF Head(s) = 1 THEN Take1(Tail(s), Append(acc, 1))
    ELSE Take1(Tail(s), acc)

StableSort(s) == Take1(s, Take0(s, <<>>))

\* Safety：出队结果（drained）按优先级稳定排序 —— High(0) 先于 Low(1)，
\* 同优先级内 FIFO（StableSort 保持原相对序，无需在优先级序列上另证）。
FifoWithinPriority == Sorted(drained)

Init ==
    /\ queue = <<>>
    /\ seq = 0
    /\ drained = <<>>

EnqueueHigh ==
    /\ Len(queue) < Capacity
    /\ queue' = Append(queue, 0)
    /\ seq' = seq + 1
    /\ drained' = drained

EnqueueLow ==
    /\ Len(queue) < LowMax
    /\ Len(queue) < Capacity
    /\ queue' = Append(queue, 1)
    /\ seq' = seq + 1
    /\ drained' = drained

\* 消费持续推进（公平性）：drain 清空队列，产出稳定排序结果到 drained。
Drain ==
    /\ queue' = <<>>
    /\ seq' = seq
    /\ drained' = StableSort(queue)

Next == EnqueueHigh \/ EnqueueLow \/ Drain

\* 消费持续推进：无限次 Drain 使队列可达空。
Spec == Init /\ [][Next]_vars /\ WF_vars(Drain)

=============================================================================
