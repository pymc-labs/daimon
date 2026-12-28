-------------------------- MODULE CiDeployGate --------------------------
EXTENDS TLC

CONSTANTS TagBeforeTests, TagAfterSuperseded
VARIABLES tests, deploy, canonical
vars == <<tests, deploy, canonical>>

Init == /\ tests = "pending"
        /\ deploy = "idle"
        /\ canonical = FALSE

PassTests ==
    /\ tests = "pending"
    /\ tests' = "passed"
    /\ UNCHANGED <<deploy, canonical>>

FailTests ==
    /\ tests = "pending"
    /\ tests' = "failed"
    /\ UNCHANGED <<deploy, canonical>>

StartDeploy ==
    /\ deploy = "idle"
    /\ deploy' = "running"
    /\ UNCHANGED <<tests, canonical>>

Supersede ==
    /\ deploy = "idle"
    /\ deploy' = "superseded"
    /\ UNCHANGED <<tests, canonical>>

FinishDeploy ==
    /\ deploy = "running"
    /\ deploy' = "passed"
    /\ UNCHANGED <<tests, canonical>>

FailDeploy ==
    /\ deploy = "running"
    /\ deploy' = "failed"
    /\ UNCHANGED <<tests, canonical>>

TagCanonical ==
    /\ ~canonical
    /\ \/ deploy = "passed"
       \/ TagAfterSuperseded /\ deploy = "superseded"
    /\ TagBeforeTests \/ tests = "passed"
    /\ canonical' = TRUE
    /\ UNCHANGED <<tests, deploy>>

Next == PassTests \/ FailTests \/ StartDeploy \/ Supersede
        \/ FinishDeploy \/ FailDeploy \/ TagCanonical
Spec == Init /\ [][Next]_vars

TypeOK == /\ tests \in {"pending", "passed", "failed"}
          /\ deploy \in {"idle", "running", "passed", "failed", "superseded"}
          /\ canonical \in BOOLEAN

PromotableOnlyAfterStagingPass == canonical => (tests = "passed" /\ deploy = "passed")

=========================================================================
