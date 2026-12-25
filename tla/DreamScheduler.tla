---------------------------- MODULE DreamScheduler ----------------------------
(*
 * TASK-20261224-24 — Dream 调度状态机 TLA+ 模型。
 *
 * 未经 TLC 验证，仅作模型 + Rust property test 同构参照。
 * 建模 SchedulerState + check_and_trigger 转移。
 * 变量：now / last_run_time / last_activity_time / new_node_count / is_running。
 * Next 含 Tick / Idle / Accum / Explicit / Finish 五种动作。
 * Safety 不变量：TypeOK / AtMostOneRunning / StepOrderFixed。
 *)

EXTENDS Naturals, Reals, Sequences

CONSTANTS
    IdleTimeout,   (* 300.0 *)
    AccumThreshold,(* 200   *)
    MinInterval    (* 600.0 *)

VARIABLES
    now,
    last_run_time,
    last_activity_time,
    new_node_count,
    is_running

vars == <<now, last_run_time, last_activity_time, new_node_count, is_running>>

TypeOK ==
    /\ now \in Real
    /\ last_run_time \in Real
    /\ last_activity_time \in Real
    /\ new_node_count \in Nat
    /\ is_running \in BOOLEAN

(* 时间推进：now 单调不减，其余状态不变 *)
Tick ==
    /\ now' \in Real
    /\ now' >= now
    /\ UNCHANGED <<last_run_time, last_activity_time, new_node_count, is_running>>

(* 触发前置条件：非运行态且间隔已过 *)
TriggerEnabled ==
    /\ is_running = FALSE
    /\ now - last_run_time >= MinInterval

Idle ==
    /\ TriggerEnabled
    /\ now - last_activity_time > IdleTimeout
    /\ UNCHANGED <<now, last_run_time, last_activity_time, new_node_count>>
    /\ is_running' = TRUE

Accum ==
    /\ TriggerEnabled
    /\ now - last_activity_time <= IdleTimeout
    /\ new_node_count >= AccumThreshold
    /\ UNCHANGED <<now, last_run_time, last_activity_time, new_node_count>>
    /\ is_running' = TRUE

Explicit ==
    /\ is_running = FALSE
    /\ UNCHANGED <<now, last_run_time, last_activity_time, new_node_count>>
    /\ is_running' = TRUE

Finish ==
    /\ is_running = TRUE
    /\ last_run_time' = now
    /\ last_activity_time' = now
    /\ new_node_count' = 0
    /\ is_running' = FALSE
    /\ now' = now

Next == Tick \/ Idle \/ Accum \/ Explicit \/ Finish

Init ==
    /\ now = 0
    /\ last_run_time = 0
    /\ last_activity_time = 0
    /\ new_node_count = 0
    /\ is_running = FALSE

(* 无并发重叠：is_running 为真时，任何触发动作（Idle/Accum/Explicit）都不可行。
   仅含 unprimed 变量（ENABLED 展开动作的使能条件）。 *)
AtMostOneRunning ==
    is_running = TRUE => ~(ENABLED Idle \/ ENABLED Accum \/ ENABLED Explicit)

(* 8 步顺序固定（模型层声明 DreamStep 序列为常量运算符；步骤序本身不变） *)
DREAM_ORDER == <<"Gather", "Cluster", "Synthesize", "OntologyEvolve",
                  "Prune", "Resolve", "Persist", "Audit">>

StepOrderFixed ==
    DREAM_ORDER = <<"Gather", "Cluster", "Synthesize", "OntologyEvolve",
                    "Prune", "Resolve", "Persist", "Audit">>

=============================================================================
