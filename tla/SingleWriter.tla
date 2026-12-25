---------------------------- MODULE SingleWriter ----------------------------
\* SHM-RS M2 单写者互斥 + 公平性状态机。
\* 未经 TLC 验证，仅作模型 + property test 同构参照。

EXTENDS Naturals

VARIABLES writing

vars == <<writing>>

\* 类型不变式：writing 为布尔（0/1）。
TypeInvariant == writing \in {0, 1}

\* Safety：同一时刻至多一个写者。
AtMostOneWriter == writing <= 1

Init == writing = 0

WriterStarts == writing = 0 /\ writing' = 1
WriterFinishes == writing = 1 /\ writing' = 0

Next == WriterStarts \/ WriterFinishes

\* 弱公平：写者最终完成（WriterFinishes 被公平执行）。
Spec == Init /\ [][Next]_vars /\ WF_vars(WriterFinishes)

=============================================================================
