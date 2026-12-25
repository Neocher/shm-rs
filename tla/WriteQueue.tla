----------------------------- MODULE WriteQueue -----------------------------
\* SHM-RS M2 有界队列 + 优先级 + 背压状态机。
\* 未经 TLC 验证，仅作模型 + property test 同构参照。

EXTENDS Naturals, Sequences

CONSTANT Capacity, LowMax

ASSUME LowMax < Capacity

VARIABLES queue, seq

vars == <<queue, seq>>

\* queue：入队序的优先级序列（0=High，1=Low）；seq 为单调序号。
TypeInvariant ==
    /\ queue \in Seq({0, 1})
    /\ seq \in Nat

\* Safety：队列有界。
QueueBounded == Len(queue) <= Capacity

\* Safety：出队序按优先级 0 先于 1；同优先级内由 seq 保证 FIFO。
\* （模型里 queue 保存入队序，出队 = 稳定排序；此不变量约束优先级单调。）
FifoWithinPriority ==
    \A i \in 1..(Len(queue)-1): queue[i] <= queue[i+1]

\* Safety：低优先级条目只能出现在前 LowMax 个位置（低准入闸）。
LowAdmissionGate ==
    \A i \in 1..Len(queue): queue[i] = 1 => i <= LowMax

Init ==
    /\ queue = <<>>
    /\ seq = 0

EnqueueHigh ==
    /\ Len(queue) < Capacity
    /\ queue' = Append(queue, 0)
    /\ seq' = seq + 1

EnqueueLow ==
    /\ Len(queue) < LowMax
    /\ Len(queue) < Capacity
    /\ queue' = Append(queue, 1)
    /\ seq' = seq + 1

\* 消费持续推进（公平性）：drain 清空队列。
Drain ==
    /\ queue' = <<>>
    /\ seq' = seq

Next == EnqueueHigh \/ EnqueueLow \/ Drain

\* 消费持续推进：无限次 Drain 使队列可达空。
Spec == Init /\ [][Next]_vars /\ WF_vars(Drain)

=============================================================================
