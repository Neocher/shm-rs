---------------------------- MODULE DreamScheduler ----------------------------
(*
 * TASK-20261224-24 — Dream 调度状态机 TLA+ 模型。
 *
 * 未经 TLC 验证，仅作模型 + Rust property test 同构参照。
 * 建模 SchedulerState + check_and_trigger 转移。
 * 变量：last_run_time / last_activity_time / new_node_count / is_running。
 * Next 含 Idle / Accum / Explicit / Finish 四种动作。
 * Safety 不变量：TypeOK / AtMostOneRunning / StepOrderFixed。
 *)

EXTENDS Naturals, Reals, Sequences

CONSTANTS
    IdleTimeout,   (* 300.0 *)
    AccumThreshold,(* 200   *)
    MinInterval    (* 600.0 *)

VARIABLES
    last_run_time,
    last_activity_time,
    new_node_count,
    is_running

vars == <<last_run_time, last_activity_time, new_node_count, is_running>>

TypeOK ==
    /\ last_run_time \in Real
    /\ last_activity_time \in Real
    /\ new_node_count \in Nat
    /\ is_running \in BOOLEAN

(* 触发前置条件：非运行态且间隔已过 *)
TriggerEnabled ==
    /\ is_running = FALSE
    /\ now - last_run_time >= MinInterval

Idle ==
    /\ TriggerEnabled
    /\ now - last_activity_time > IdleTimeout
    /\ last_run_time' = last_run_time
    /\ last_activity_time' = last_activity_time
    /\ new_node_count' = new_node_count
    /\ is_running' = TRUE

Accum ==
    /\ TriggerEnabled
    /\ now - last_activity_time <= IdleTimeout
    /\ new_node_count >= AccumThreshold
    /\ last_run_time' = last_run_time
    /\ last_activity_time' = last_activity_time
    /\ new_node_count' = new_node_count
    /\ is_running' = TRUE

Explicit ==
    /\ is_running = FALSE
    /\ last_run_time' = last_run_time
    /\ last_activity_time' = last_activity_time
    /\ new_node_count' = new_node_count
    /\ is_running' = TRUE

Finish ==
    /\ is_running = TRUE
    /\ last_run_time' = now
    /\ last_activity_time' = now
    /\ new_node_count' = 0
    /\ is_running' = FALSE

Next == Idle \/ Accum \/ Explicit \/ Finish

Init ==
    /\ last_run_time = 0
    /\ last_activity_time = 0
    /\ new_node_count = 0
    /\ is_running = FALSE

(* 无并发重叠：is_running 为真时，任何触发动作（Idle/Accum/Explicit）都不可行 *)
AtMostOneRunning ==
    is_running = TRUE => ~(Idle \/ Accum \/ Explicit)

(* 8 步顺序固定（模型层声明 DreamStep 序列不随转移改变；步骤序本身为常量） *)
StepOrderFixed ==
    DREAM_ORDER = <<"Gather", "Cluster", "Synthesize", "OntologyEvolve",
                    "Prune", "Resolve", "Persist", "Audit">>

=============================================================================
